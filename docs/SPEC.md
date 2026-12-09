# 接口与数据契约规范

## 1. 核心领域数据结构

### 1.1 搜索曝光记录 (`DepotSearchImpression`)
- `depot_id: str`：区域中心仓编码（如 `"CN-JN-01"`, `"CN-WH-02"`）。
- `query_id: str`：检索请求流水号。
- `slot_idx: int`：排序展示槽位序号（`>= 0`）。
- `sku_code: str`：重卡零配件 OEM/替换件号（空串或 `"PAD_SLOT"` 视作补位槽）。
- `stock_qty: int`：当前仓可用库存量（`<= 0` 触发补位零掩码）。
- `is_padding: bool`：显式补位标记。
- `query_ts: int`：请求发生时间戳（Unix 秒）；若超过 `window_cutoff_ts`，进入未来时间窗拦截。
- `clicked: int`：点击标签（`0` 或 `1`）。
- `features: tuple[float, ...]`：五维原始特征 `(oem_fit_score, lead_time_hours, tonnage_match, inventory_depth, unit_price_log)`。

### 1.2 分片统计归约 (`DepotStatShard`)
- `shard_id: str`：分片唯一标识。
- `depot_id: str`：所属中心仓。
- `norm_version: int`：生成该分片时绑定的归一化规则版本。
- `valid_count: int`：参与有效统计的非补位样本数。
- `padded_count: int`：被掩码过滤的补位样本数。
- `anchor: tuple[str, ...]`：首条有效样本的十进制字符串锚点。
- `sum_delta: tuple[str, ...]`：相对锚点的一阶高精度偏移和。
- `sum_sq_delta: tuple[str, ...]`：相对锚点的二阶高精度偏移平方和。

### 1.3 规则账本快照 (`NormRuleSnapshot`)
- `norm_version: int`：规则版本递增号。
- `lock_rev: int`：乐观锁单调递增修订号。
- `active: bool`：是否为当前生效版本。
- `means: tuple[float, ...]`：各维特征全局均值。
- `variances: tuple[float, ...]`：各维特征全局方差（受 `variance_floor` 保护）。
- `weights: tuple[float, ...]`：精排线性权重向量。
- `step_index: int`：累计微批更新步数。

## 2. CLI 命令规范

- `python3 -m truckpart_rank_norm.cli demo`：运行多仓摄取、掩码、分片归约、权重更新、SQLite WAL 提交及回滚演示，输出 JSON 报告。
- `python3 -m truckpart_rank_norm.cli bench --items N`：构造 `N` 条多仓曝光数据，执行等价性检验与 `tracemalloc` 内存线性度探针，输出 JSON 指标。
- `python3 -m truckpart_rank_norm.cli fault-replay`：复现未来时间窗越界、大基数偏置、补位污染、并发乐观锁冲突、幂等重复提交、分片撤回及规则回滚拦截等故障场景。
- `python3 -m truckpart_rank_norm.cli batch-replay [--items N] [--perf-items N]`（别名 `batch-recovery`/`recovery-replay`/`batch-resume`）：复现批次跑到一半重启、已报仓免重传、各仓补报交错、乱序重试、交付幂等不重复入账、慢仓不阻塞后续批次与交付裁定，并输出全部一致性检查与 ≤2× 耗时/峰值内存比率；任一检查失败时进程退出码为 1。
- `python3 -m truckpart_rank_norm.cli serve --host 0.0.0.0 --port 8000`：启动标准库 `ThreadingHTTPServer`。

## 3. HTTP API 端点规范

- `GET /healthz`：健康检查，返回 `200` 与 `{"status": "ok", ...}`。
- `GET /routes`：列出所有已注册路由及 HTTP 方法。
- `POST /api/v1/batches/score`：提交多仓检索曝光微批，执行掩码、归约、偏斜阻尼与排序打分。
- `POST /api/v1/ledger/commit`：提交规范化统计与权重更新，校验 `expected_lock_rev` 与 `idempotency_key`。
- `POST /api/v1/ledger/rollback`：回滚至历史 `target_version`，隔离陈旧分片与累积缓存。
- `GET /api/v1/ledger/state`：查询当前活跃规则版本、`lock_rev` 与已登记分片。
- `GET /api/v1/probe/parity`：执行即席多模式一致性校验证明并返回误差摘要。
- `POST /api/v1/batches/create`：登记批次清单 `{batch_id?, depot_ids[], priority?, idempotency_key?, note?}`，返回持久化 `BatchRunRecord`。
- `POST /api/v1/batches/report`：提交某仓的一个补报分块 `{batch_id, depot_id, items[], report_id?, idempotency_key?, chunk_index?}`；同一 `report_id`/幂等键 + 同一规范化负载返回原回执（`replayed=true`）且不追加台账；负载不同返回 `409 BatchReportConflictError`。
- `POST /api/v1/batches/resume`：重启恢复 `{batch_id, deliver?=true}`，返回 `BatchResumeReport`（已报/缺失仓、是否就绪、交付结果）；已报仓状态持久化，无需重传。
- `POST /api/v1/batches/deliver`：对就绪批次执行确定性重组并经 WAL 账本幂等交付 `{batch_id, idempotency_key?}`；重复调用返回同一 `norm_version/lock_rev/result_digest`。
- `POST /api/v1/batches/adjudicate`：返回确定性交付裁定序列 `{decisions[]}`（`DELIVER`/`WAIT`/`SKIP`，含 `rank` 与原因）；`deliver_next=true` 时同时交付排名最高的就绪批次。排序键为 `(-priority, ready_at, created_at, batch_id)`。
- `POST /api/v1/batches/score-concurrent`：线程池并发评分多个就绪批次，每批先把当前台账权重快照写入 `batch_weight_bindings`，返回各批 `result_digest/binding_digest`。
- `POST /api/v1/batches/replay`：在服务端运行完整 `batch-replay` 场景并返回报告。
- `GET /api/v1/batches`：列出全部批次；`GET /api/v1/batches/{batch_id}`：批次状态；`GET /api/v1/batches/{batch_id}/ledger`：批次台账流水与权重绑定；`GET /api/v1/batches/{batch_id}/audit`：从持久化报告与绑定权重重算复核；`GET /api/v1/batches/{batch_id}/reconcile`：报告/分数/绑定/入账对账。
- 未知路径统一返回 `404` JSON 错误体 `{"error": "not_found", "path": ...}`。

## 4. 批次恢复与交付裁定契约（`batch_recovery`）

- **`BatchRunRecord`**：批次主记录，含 `batch_id`、清单仓 `expected_depot_ids`、已报仓 `received_depot_ids`、状态机 `OPEN→RECEIVING→READY→DELIVERED`（失败 `FAILED`）、`priority`（HIGH=3/NORMAL=2/LOW=1 或整数）、`ready_at/delivered_at`、绑定的 `bound_norm_version/bound_lock_rev/bound_digest`、交付的 `ledger_norm_version/ledger_lock_rev`、`result_digest` 与 `delivery_idem_key`。
- **`DepotReportReceipt`**：仓报告回执，含 `report_id`、`payload_hash`（规范化键序 JSON 的 SHA-256）、`item_count/canonical_key_count`、`replayed` 与恢复后的缺失仓列表。
- **`BatchWeightBindingRecord`**：每次评分（并发 `CONCURRENT_SCORE`、交付 `DELIVERY`、乐观锁重基 `REBASE`）持久化的权重快照 bundle（stats + weights + version + lock_rev + 自洽 digest），使任意已交付分数都能从该批台账重算复核。
- **`BatchLedgerEntry`**：批次本地追加式台账（`BATCH_CREATED/DEPOT_REPORT_RECEIVED/BATCH_WEIGHT_BINDING/BATCH_DELIVERY`），`idempotency_key` 唯一约束保证重试不重复入账；全局规则账本的 `idempotency_keys` 以 `batch-delivery:{batch_id}` 为键提供第二层去重，并支持“提交后、本地落账前崩溃”的幂等恢复。
- **等价性不变量**：批次由持久化报告重组时，经 `execute_batch_pipeline` 复用与 `RankNormCoordinator.score_batch` 完全相同的规范键排序、十进制高精度归约、偏斜阻尼、梯度累积与 8 位小数评分路径；乱序/分块/重试/重启不改变 `scored_slots`、`means/variances` 与权重（实测逐位相等，digest 一致）。
- **性能预算**：`measure_recovery_overhead(N)` 沿用项目既有 `tracemalloc` + `perf_counter` 约定，对比恢复全生命周期与连续整批提交的耗时/峰值内存，比率须 `≤ 2.0`（N=480 实测约 1.5× 时间、1.1× 内存；N=2000 约 1.6–1.9×/1.1×）。
