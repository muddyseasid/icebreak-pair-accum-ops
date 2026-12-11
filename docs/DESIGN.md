# 系统架构设计 (`DESIGN.md`)

## 1. 业务背景与数值挑战

极地科考破冰补给船期拼配任务需要把多条冰区航段、多艘破冰护航船与科考补给船的实时海冰遥测数据聚合为统一的编队排序得分，并基于候选批持续更新排序特征权重。实际调度链路中存在以下典型数值与一致性风险：

1. **批切分与分片顺序漂移**：同一批船期候选在不同调度节点上可能以逐条流式、小微批、全量合批、乱序到达或按航道多路分片方式进入计算，普通浮点左折叠会因结合律失效导致均值、方差与排序权重出现分叉。
2. **高基线冰厚阻力灾难性抵消**：深海极区连续冰脊阻力观测值常带有 `1e9` 量级背景偏置而有效变化仅在 `1e-3 ~ 1e1` 区间，直接平方求差会产生严重有效数字丢失甚至负方差。
3. **空航段与封冻填充污染**：封冻禁航航段、零可用舱位船期或微批对齐填充位若参与均值、方差、指数权重或梯度分母统计，会拉偏正常航段排序。
4. **极端浮冰风险分溢出与下溢**：强风压冰槽或冰坝告警会产生绝对值超过 `1000` 的原始排序 logits，直接指数运算会触发浮点溢出或全零下溢。
5. **未来遥测穿越**：晚于当前裁决水位的未来冰情观测若混入历史批次统计，会破坏排序训练与回放的因果边界。
6. **并发改版、重复投递与换版脏累积**：规则库并发更新、网络重试导致批次重复计入、迟到分片需要撤回，以及规则回滚后旧版本残余微批梯度混入新版本，都会破坏检查点可追溯性。

## 2. 模块边界与 DAG 依赖图

系统由 `src/icebreak_pair_accum/` 下 7 个物理独立子包与顶层编排层构成，严格遵守单向有向无环图（DAG）：

```text
packice_leg_intake (Level 0)           polar_epoch_store (Level 0)
        |                                          |
        +-------------------+                      |
        |                   |                      |
        v                   v                      |
hull_escort_align     floe_drift_arbiter           |
    (Level 1)             (Level 1)                |
        |                   |                      |
        +---------+---------+                      |
                  |                                |
                  v                                |
          convoy_rank_merge (Level 2)              |
                  |                                |
                  +----------------+---------------+
                                   |
                                   v
                          cargo_weight_step (Level 3)
                                   |
                                   v
                         convoy_order_bench (Level 4)

routing_arbiter (Level 0, 纯函数裁决)  ──读取──>  workflow 影子/主航道统计与 polar_epoch_store 规则
```

顶层 `workflow.py` 串联运行期 6 个业务子包，并将 `polar_epoch_store` 中当前生效的 `PolarEpochRule` 显式下发至 `packice_leg_intake`、`hull_escort_align`、`floe_drift_arbiter` 与 `cargo_weight_step` 四个下游模块，确保规则切换或回滚在全链路同步生效。`routing_arbiter` 不持有可变状态、不写入存储，仅消费工作流传入的统计快照，故可置于 DAG Level 0 而不引入环依赖。

## 3. 核心算法与状态一致性设计

### 3.1 规范排序与因果水位过滤 (`packice_leg_intake`)
- 候选航段按规范主键 `(voyage_id, leg_seq, vessel_id)` 确定性排序。
- 严格拦截 `observed_ts > watermark_ts` 的超前观测，仅记入水位拦截计数，不进入任何下游统计。
- 对封冻禁航、可用舱位非正、负阻力哨兵及显式填充标记统一打上 `is_masked=True` 掩码，确保其在后续模块中零贡献。

### 3.2 锚点平移中心化与退化保护 (`hull_escort_align`)
- 以规则下发的 `baseline_resistance_kpa`（或桶内首个有效样本规范锚点）作为平移原点计算偏移量 `d = x - anchor`，再通过平行轴定理精确换算至组内均值与二阶中心矩，避免大基线平方相减导致的精度崩塌。
- 对空桶或全掩码桶直接返回零状态；对零方差常量桶将标准化结果安全归零，避免除零或 `NaN`。

### 3.3 规范键成对补偿折叠与定标累加 (`convoy_rank_merge`)
- 每个有效航段贡献先映射为规范键有序项，通过误差补偿二元求和二叉树执行成对折叠，并在 `ShardAccumulator` 内维护基于固定锚点与定标高精度整数（`10^12` 尺度）的一阶、二阶及梯度累加槽位。
- 由于定标整数加法同时满足精确结合律与交换律，逐条、微批、合批、乱序与任意分片合并均得到完全一致的统计矩与梯度和；同时支持对迟到船期贡献执行精确减法撤回。
- 累加器仅按航道桶维护常数级状态，整体流式处理内存严格保持 O(N) 线性增长，不保留二次方历史缓存。

### 3.4 最大值平移权重与离群隔离 (`floe_drift_arbiter`)
- 先过滤掩码航段、非有限值以及漂移压力超过 `max_drift_kpa` 的离群航段，强制其排序权重为 `0.0`。
- 对剩余有效航段减去组内最大原始得分并按温度缩放，屏蔽低于 `-700.0` 的下溢项后进行成对补偿求和归一，确保极端量级下无溢出、无下溢且有效权重和恒为 `1.0`。

### 3.5 微批梯度累积与版本隔离 (`cargo_weight_step`)
- 微批提交仅把规范归约后的梯度和与有效计数累加至当前绑定 `epoch_id` 的待提交槽位；执行 `flush_step` 时基于总有效样本数求均、做 L2 范数限幅并按衰减学习率更新四维排序权重。
- 任意跨版本微批写入都会触发 `VersionGuardError`；当规则切换或回滚发生时，旧版本尚未刷盘的待提交累积器会被原子清空隔离。

### 3.6 SQLite WAL 事务与检查点 (`polar_epoch_store`)
- 开启 `PRAGMA journal_mode=WAL` 与 `busy_timeout`，所有写入操作包裹在 `BEGIN IMMEDIATE` 事务内。
- 规则发布与检查点保存均执行 `expected_version` / `expected_revision` 乐观锁比对，冲突时抛出 `VersionConflictError`。
- 批次提交以 `batch_key` 作为唯一幂等键，重复重放不重复记账；支持幂等撤回与原子回滚至历史规则版本。

### 3.7 检查点精确状态与回滚重建
- `ShardAccumulator` / `CorridorAccumulator` 提供 `to_exact_state` / `from_exact_state`，将定标整数槽位（`10^12` 尺度）、锚点、平移最大 logit、指数分母与加权优先级分子无损序列化。
- `save_checkpoint` 把该状态嵌入 `corridor_stats_json` 的保留键 `__exact_state__`，人读统计视图保持不变；回滚或进程重启时 `workflow._restore_accumulator` 据此无损重建累加器，旧版无内嵌状态的检查点回退为空累加器，不伪造精度。

### 3.8 双版本影子试跑与预算裁决
- 影子规则以 `mode="shadow"` 持久化且不激活；`submit_convoy_batch(shadow_epoch_id=...)` 复用同一套 intake→align→arbitrate→reduce 无状态管线，但写入按影子版本隔离的 `_shadow_accumulators`，不触碰提交表、主累加器、stepper 与检查点——新规试跑期间主规则照常发布名次。
- `promote_shadow_epoch` 在单个 `BEGIN IMMEDIATE` 事务内同时做乐观版本校验与「目标行仍为未激活 shadow」状态校验，并发提升严格单赢家；请求级 `expected_epoch_id` 围栏让钉在过期版本上的生产者在任何写入前收到 `VersionGuardError`（HTTP 409）。
- `routing_arbiter` 以 O(K) 纯标准库计算排名/权重/优先级漂移与隔离增量比，结合最小样本数输出确定性 `promote`/`hold`/`rollback` 与逐条依据；裁决自身用 perf_counter 与 tracemalloc 快照计量，超预算（默认 5ms、256KiB）强制 `hold`，回答「久等错过补给窗口、早切打乱编队」的换版时机问题。

## 4. Phase-2 落地与后续预留

1. **动态混合微批拼装对齐**：`packice_leg_intake` 与 `convoy_rank_merge` 之间的 `bucket_packing_hint` 扩展字段继续保留，后续可支持多航道动态变长拼批与异构填充对齐。
2. **双版本影子回滚隔离（已落地）**：`polar_epochs` 的 `mode` 与 `parent_epoch_id` 字段已驱动主备双版本并行影子打分、独立累积器隔离、单赢家提升与回滚重建；后续可扩展为多影子并行 A/B。
3. **自适应离群分片降权与增量对账快照（部分落地）**：`escort_checkpoints.corridor_digest` 与检查点内嵌精确状态已支持增量摘要对账与精确恢复；连续滑窗分片可信度降权仍为后续扩展。
