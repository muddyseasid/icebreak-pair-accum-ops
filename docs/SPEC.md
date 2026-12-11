# 接口与行为规格说明书 (`SPEC.md`)

## 1. 数据契约与数值不变量

### 1.1 候选航段输入 (`LegCandidate`)
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `voyage_id` | `str` | 极地补给航次编号 |
| `leg_seq` | `int` | 航次内航段序号 |
| `vessel_id` | `str` | 破冰护航船或补给船标识 |
| `corridor` | `str` | 冰区航道分区名称（如 `ross_east`、`prydz_bay`） |
| `observed_ts` | `int` | 海冰遥测观测 Unix 时间戳（秒） |
| `ice_resistance_kpa` | `float` | 实测冰厚阻力（允许带 `1e9` 量级高基线偏置） |
| `hull_class_score` | `float` | 船体抗冰等级与航段匹配度 |
| `available_tonnage` | `float` | 可用补给装载吨位（`<= 0` 触发零舱位掩码） |
| `floe_drift_kpa` | `float` | 浮冰漂移挤压力（超过规则上限触发离群隔离） |
| `raw_rank_logit` | `float` | 初始编队拼配排序分（支持 `[-1500, +1500]` 极端量级） |
| `target_priority` | `float` | 科考站补给优先级目标值 |
| `ice_locked` | `bool` | 是否处于封冻禁航状态 |
| `is_padding` | `bool` | 是否为微批对齐填充占位项 |

### 1.2 批不变与数值精度不变量
1. **五态等价不变量**：同一组候选航段以逐条（batch=1）、微批（batch=3/4）、全量合批、随机乱序、多路分片五种方式送入流水线后，最终航道均值、方差、排序权重与更新后的四维特征权重最大绝对偏差严格小于 `1e-12`。
2. **掩码零贡献不变量**：向有效候选批中追加任意数量的填充项、封冻禁航项或零舱位项，有效样本数、均值、方差、有效权重分布及梯度更新结果必须完全不变。
3. **高基线抗抵消不变量**：冰厚阻力围绕 `1e9` 波动 `1e-3 ~ 1e1` 时，中心化标准差与理论值相对误差小于 `1e-9`，不得出现负方差或有效数字塌缩。
4. **极端排序分稳定性不变量**：`raw_rank_logit` 在 `[-1500.0, +1500.0]` 范围波动时，归一权重严格为有限值且落在 `[0.0, 1.0]`，存在有效样本时权重和误差小于 `1e-12`。
5. **因果水位不变量**：所有 `observed_ts > rule.watermark_ts` 的样本在接入阶段即被隔离拦截，不进入后续任何数值归约或权重更新。
6. **幂等、撤回与版本隔离不变量**：相同 `batch_key` 重放不会重复累积；已提交批次撤回后状态精确还原；规则版本回滚会立即清空旧版本未提交的微批梯度累积器。

## 2. CLI 子命令规格

| 命令 | 参数 | 输出 |
| --- | --- | --- |
| `python3 -m icebreak_pair_accum.cli demo` | `--db`（默认内存）, `--seed` | JSON 诊断摘要（规则版本、五态最大偏差、隔离计数、水位、检查点摘要） |
| `python3 -m icebreak_pair_accum.cli bench` | `--items`, `--batches`, `--seed` | JSON 基准报告（总条目、吞吐量、P95 延迟、`tracemalloc` 峰值与每项字节数） |
| `python3 -m icebreak_pair_accum.cli fault-replay` | `--seed` | JSON 对拍与故障回放报告（五态误差、填充误差、乐观锁冲突、幂等重放、撤回与回滚隔离校验） |
| `python3 -m icebreak_pair_accum.cli serve` | `--host`, `--port`, `--db` | 启动 HTTP 服务 |

## 3. HTTP API 规格

- `GET /healthz` → `200 OK`
  - 返回 `{"status": "ok", "service": "icebreak_pair_accum", "active_epoch": "...", "checkpoint_digest": "..."}`
- `GET /routes` → `200 OK`
  - 返回所有可用方法与路径列表。
- `POST /api/v1/polar/convoys` → `200 OK`（重复 `batch_key` 返回 `idempotent_replay: true`；参数错误返回 `400`；版本冲突返回 `409`）
  - 请求体：`{"batch_key": "...", "legs": [...], "flush": true}`
  - Phase-2 可选字段：
    - `expected_epoch_id`：将请求钉在指定规则版本上；与当前活跃版本不一致时在任何状态变更前拒绝并返回 `409 version_conflict`（过期生产者围栏）。
    - `shadow_epoch_id`：以只读影子模式评估该批船期，主规则继续按旧规发布名次；影子结果不写提交记录、不更新主权重与检查点。
  - 响应体：包含接入统计、浮冰隔离统计、航道归约结果、权重更新状态与检查点摘要（影子模式另含 `shadow_mode`、影子/主航道对照与影子计数）。
- `GET /api/v1/polar/state` → `200 OK`
  - 返回当前生效规则、排序权重向量、待提交微批计数、各航道累计状态、活跃影子版本列表与最新检查点。
- `GET /api/v1/polar/audit` → `200 OK`
  - 返回提交记录列表、撤回记录与规则版本历史。
- `POST /api/v1/polar/rollback` → `200 OK`（目标版本不存在返回 `404`）
  - 请求体：`{"target_epoch_id": "...", "reason": "..."}`
  - 响应体：回滚后的生效规则、被清理的旧版本未提交梯度计数、从最新检查点**精确重建的目标版航道累计**（`restored_corridor_stats`）与新状态摘要。
- `POST /api/v1/polar/shadow-epochs` → `200 OK`（乐观锁冲突返回 `409`，参数错误返回 `400`）
  - 请求体：新规则全量字段 + `expected_version`；以 `mode="shadow"`、`is_active=false` 发布，不影响主规则。
- `POST /api/v1/polar/promote-shadow` → `200 OK`（乐观锁/重复提升冲突返回 `409`，未知版本返回 `404`）
  - 请求体：`{"shadow_epoch_id": "...", "expected_version": N, "reason": "..."}`
  - 单赢家原子提升：`BEGIN IMMEDIATE` 内校验目标行仍为未激活 `shadow`，并发提升仅一个成功。
- `POST /api/v1/polar/arbitrate` → `200 OK`（无影子试跑数据返回 `400`，未知影子版本返回 `404`）
  - 请求体：`{"shadow_epoch_id": "...", "primary_regression": false}`
  - 响应体：`promote` / `hold` / `rollback` 裁决、目标版本、是否在预算内、逐条依据 `reasons`、各项漂移指标与本次裁决实测时延/内存开销。
- `GET /api/v1/polar/shadow-state?shadow_epoch_id=...` → `200 OK`
  - 返回只读影子试跑的规则、影子航道累计与批次/隔离计数。

## 4. 存储表结构 (`polar_epoch_store`)

1. `polar_epochs`：记录冰级规则版本、版本号、水位、冰厚基线、漂移上限、温度、学习率、范数限幅、衰减率、激活标志及扩展字段（`mode`、`parent_epoch_id`）。
2. `convoy_commits`：以 `batch_key` 为主键记录所属 `epoch_id`、批次指纹、有效与隔离计数、撤回标记与撤回原因。
3. `escort_checkpoints`：记录检查点修订号 `revision`、关联 `epoch_id`、步数、权重向量 JSON、航道摘要 JSON 与 SHA-256 摘要值。
   - 航道摘要 JSON 在保留人读统计视图的同时，于保留键 `__exact_state__` 内嵌每个航道累加器槽位的**无损定标整数状态**（`scaled_sum_d`、`scaled_sum_d2`、`scaled_grad_sums`、锚点、平移最大 logit、指数分母等），供回滚/重启精确重建 `ShardAccumulator`；无该键的历史检查点仍可读取，按空累加器兜底。

## 5. 双版本影子与换版裁决约定（Phase-2 已落地）

- `POST /api/v1/polar/convoys` 的 `packing_mode` 仍为后续预留；`shadow_epoch_id` 已实现：影子试跑与主规则消费同一批候选，但走独立的只读影子流水线与独立 `ShardAccumulator`，主规则名次、权重、提交记录与检查点完全不变。
- 影子规则以 `polar_epochs.mode = "shadow"`、`is_active = 0` 持久化；`promote_shadow_epoch` 在单个 `BEGIN IMMEDIATE` 事务内完成乐观版本校验 + 影子行状态校验 + 激活切换，保证并发转正式只有一个赢家，其余返回 `409`。
- `expected_epoch_id` 提供请求级版本围栏：钉在过期版本上的请求在任何数值归约或写入前抛出 `VersionGuardError` 并映射为 `409`。
- `routing_arbiter` 为纯标准库 O(K) 裁决服务：基于影子/主航道统计的最大排名漂移、权重漂移、优先级漂移、隔离增量比与最小样本数，输出确定性 `promote`/`hold`/`rollback` 及可读依据；裁决过程自身用 `time.perf_counter` 与 `tracemalloc` 快照实测时延与内存，超出预算（默认 5ms / 256KiB）强制 `hold` 并在依据中标注。
- 回滚通过检查点内嵌的精确定标状态无损重建目标版航道累计与排序权重，回退后 `GET /api/v1/polar/state` 立即可读目标版累计；定标整数加法的结合/交换性保证极端冰阻批次乱序续跑与整批结果严格一致。
