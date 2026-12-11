> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 极地科考破冰补给船期拼配微批梯度累积与批不变服务 (`icebreak_pair_accum`)

面向极地科考破冰护航与补给船期拼配排序场景的纯 Python 3.11 标准库后端工程。系统围绕多护航编队候选船期的接入过滤、高基线冰厚阻力中心化归一、五态批不变分片归约、浮冰漂移异常隔离、微批梯度累积以及 SQLite WAL 冰级规则版本持久化，确保逐条流式、微批、合批、乱序与多分片执行结果保持数值一致。

## 本地运行与测试

项目仅使用 Python 3.11 标准库，无需安装任何第三方依赖，可直接运行单元测试与命令行工具：

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
pytest -q
```

常用 CLI 子命令：

```bash
# 运行极地科考船期拼配演示流程，输出结构化 JSON 诊断摘要
PYTHONPATH=src python3 -m icebreak_pair_accum.cli demo

# 运行吞吐、P95 延迟与 tracemalloc 线性内存基准测试
PYTHONPATH=src python3 -m icebreak_pair_accum.cli bench --items 600 --batches 6

# 运行五态批不变对拍与并发版本冲突、迟到船期撤回、回滚隔离演练
PYTHONPATH=src python3 -m icebreak_pair_accum.cli fault-replay

# 启动内置 HTTP API 服务
PYTHONPATH=src python3 -m icebreak_pair_accum.cli serve --host 127.0.0.1 --port 8000
```

## 架构与核心模块

系统采用严格有向无环依赖（DAG）划分 7 个独立业务子包，所有跨模块调用仅通过各子包的 `schemas.py`、`facade.py` 与 `__init__.py` 公开门面进行，并由顶层 `workflow.py` 编排：

1. `packice_leg_intake`：极地冰区航段与破冰补给船期候选批接入、因果水位过滤、封冻禁航与空舱位掩码标记、规范排序。
2. `hull_escort_align`：高基线冰厚阻力与船体抗冰等级的锚点平移中心化归一、零方差与空航段桶保护、掩码记录零贡献隔离。
3. `convoy_rank_merge`：多护航编队候选拼配特征分片归约、基于规范键的成对补偿二叉树折叠与定标累加，保障逐条、微批、合批、乱序、分片五态精确一致，并支持迟到船期撤回与累加器精确状态转储/恢复。
4. `cargo_weight_step`：补给运力拼配排序权重的微批梯度累积、L2 范数限幅、衰减调度，以及冰级规则换版与回滚时的未提交累积器隔离。
5. `floe_drift_arbiter`：浮冰漂移封道异常监测、最大值平移防上下溢指数归一权重计算，以及离群航段零权重隔离。
6. `polar_epoch_store`：基于 SQLite WAL 模式的冰级拼配规则与检查点存储（`polar_epochs`、`convoy_commits`、`escort_checkpoints`），提供 `BEGIN IMMEDIATE` 乐观锁、幂等批次去重、迟到撤回、影子规则单赢家提升与原子版本回滚。
7. `convoy_order_bench`：合成极地破冰船期生成器、五态批不变对拍验证器、故障回放器以及 `tracemalloc` O(N) 吞吐与内存基准。
8. `routing_arbiter`：纯标准库 O(K) 换版裁决器，基于影子/主规则漂移指标在实测时延与内存预算内输出 `promote`/`hold`/`rollback` 及可读依据。

## HTTP API 路由

内置 `http.server.ThreadingHTTPServer` 服务暴露以下接口（前缀 `/api/v1/polar/`）：

- `GET /healthz`：服务健康状态、当前生效冰级规则版本与检查点摘要。
- `GET /routes`：服务支持的所有 HTTP 路由清单。
- `POST /api/v1/polar/convoys`：提交极地科考破冰补给船期候选批，执行因果水位过滤、归一、裁决、归约与微批梯度累积提交，支持 `batch_key` 幂等重放；可选 `expected_epoch_id` 做过期版本围栏（不符返回 409），可选 `shadow_epoch_id` 走只读影子试跑而不影响主规则名次。
- `GET /api/v1/polar/state`：查询当前生效规则版本、各航道归约摘要、排序权重向量、活跃影子版本与最新检查点。
- `GET /api/v1/polar/audit`：查询批次提交日志、浮冰隔离统计、撤回记录与规则变更历史。
- `POST /api/v1/polar/rollback`：按目标规则版本执行原子回滚，同步隔离清空旧版本未提交梯度累积器，并从检查点精确定标状态无损重建目标版航道累计。
- `POST /api/v1/polar/shadow-epochs`：以 `mode="shadow"` 发布不激活的候选规则，供双版本并行试跑。
- `POST /api/v1/polar/promote-shadow`：乐观锁 + 影子行状态校验下单赢家原子转正式。
- `POST /api/v1/polar/arbitrate`：在实测时延/内存预算内给出换版裁决（`promote`/`hold`/`rollback`）与逐条依据。
- `GET /api/v1/polar/shadow-state`：查询只读影子试跑的航道累计与批次/隔离计数。

## Phase-2 能力与后续演进

当前实现已落地以下 Phase-2 能力（详见 [docs/DESIGN.md](docs/DESIGN.md) 与 [docs/SPEC.md](docs/SPEC.md)）：

- **双版本影子试跑**：影子规则与主规则并行消费同一批候选，影子归约完全隔离，主规则名次与权重在试跑期间保持不变。
- **请求级版本围栏与单赢家转正式**：`expected_epoch_id` 拒绝过期版本请求（409）；影子提升在单事务内做乐观锁与影子行状态双重校验，并发下仅一个成功。
- **回滚精确恢复**：检查点内嵌定标整数累加器状态，回滚或进程重启后目标版航道累计与排序权重无损重建。
- **预算内换版裁决**：`routing_arbiter` 输出带依据的 `promote`/`hold`/`rollback`，并实测自身时延与内存开销，超预算强制 `hold`。

仍保留的后续演进扩展点：

- 动态混合微批拼装对齐：支持不同航段长度与可变填充率混合微批的无偏分片归约。
- 多影子并行 A/B：在当前单影子基础上扩展多候选版本同时评估。
- 离群分片自适应降权与连续滑窗增量对账快照。

## 容器化运行（可选）

如需在容器环境中启动服务，可在项目根目录执行：

```bash
docker compose up -d --build
```

容器启动后会将服务映射至宿主机端口 `18472`（对应容器内 `8000` 端口）。
