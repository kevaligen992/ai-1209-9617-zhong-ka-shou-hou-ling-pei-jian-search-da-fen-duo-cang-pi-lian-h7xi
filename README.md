> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# truckpart_rank_norm

重卡售后零配件搜索打分多仓批量归一与稳态对齐引擎（Python 3.11 纯标准库实现）。

## Quick Start (Local Pure Python 3.11)

Zero third-party dependencies — run directly with Python 3.11 standard library:

```bash
# 1. Run full sub-second unit test suite
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src pytest -q

# 2. Probe CLI pipelines and benchmarks directly
PYTHONPATH=src python3 -m truckpart_rank_norm.cli demo
PYTHONPATH=src python3 -m truckpart_rank_norm.cli bench --items 400
PYTHONPATH=src python3 -m truckpart_rank_norm.cli fault-replay
PYTHONPATH=src python3 -m truckpart_rank_norm.cli batch-replay
# 别名：batch-recovery / recovery-replay / batch-resume

# 3. Start local stdlib HTTP API server
PYTHONPATH=src python3 -m truckpart_rank_norm.cli serve --host 0.0.0.0 --port 8000
```

## 核心能力

- **多仓搜索曝光摄取与未来时间窗拦截**：规范化重卡 OEM / 售后件号与区域中心仓标识，识别缺货补位槽并拦截越过截止时间戳的未来曝光记录。
- **补位槽零贡献掩码与大偏置稳健缩放**：对缺货槽、空槽与哨兵值执行严格零权重掩码；采用首值锚点平移二阶矩与方差下限保护，消除高基数特征消减误差与零方差除零风险。
- **多仓分片归约与单条/微批/合批严格等价**：基于规范化主键排序与高精度十进制/双倍尾数补偿累加，保障单条流式、微批切分、乱序到达与跨仓归约计算结果一致，并支持分片延迟撤回零残留漂移。
- **异常仓点击偏斜门控与规则版本隔离**：对异常高流量仓实施对数比阻尼抑制，防止单仓点击偏斜主导精排权重；对已回滚或过期规则版本执行跨模块状态隔离。
- **SQLite WAL 账本与乐观锁回滚**：基于 `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 实现规则版本变更、幂等请求去重、分片撤回及版本号原子回滚。
- **批次中断恢复与交付裁定（`batch_recovery`）**：以批次清单 + 仓报告（可分块、可乱序、可重试）为持久化检查点，重启后已报仓无需重传；同批交错/乱序重试经规范键归并与既有高精度归约管线重组，分数与权重和整批直跑逐位一致；批次台账记录每次并发评分绑定的权重快照与交付幂等流水，可重算复核；调度器按优先级/就绪时间/批次号确定性裁定交付顺序，慢仓批次等待不阻塞已就绪批次；自带 ≤2× 耗时与峰值内存闸门探针。

## 目录结构

- `src/truckpart_rank_norm/depot_sku_ingest/`：多仓曝光摄取、微批切分、补位标记与时间窗栅栏
- `src/truckpart_rank_norm/oem_pad_masker/`：特征提取、补位零贡献掩码与方差保护缩放
- `src/truckpart_rank_norm/spare_norm_reducer/`：跨仓统计量高精度归约、排列不变性与分片撤回
- `src/truckpart_rank_norm/rank_weight_accum/`：精排权重梯度累积、L2 裁剪与步长衰减
- `src/truckpart_rank_norm/stock_skew_fence/`：异常仓点击偏斜阻尼门控与陈旧规则版本栅栏
- `src/truckpart_rank_norm/catalog_wal_ckpt/`：SQLite WAL 规则账本、乐观锁提交与原子回滚
- `src/truckpart_rank_norm/batch_recovery/`：批次清单/仓报告检查点、中断恢复重组、幂等交付、权重绑定审计、交付裁定调度与 2× 性能闸门（兼容别名包 `batch_delivery`/`batch_resume`/`batch_orchestrator`/`batch_checkpoint`）
- `src/truckpart_rank_norm/sku_parity_probe/`：多模式等价性探针与 `tracemalloc` 内存线性度校验
- `src/truckpart_rank_norm/coordinator.py`、`http_api.py`、`cli.py`：端到端协调器、标准库 HTTP 服务与 CLI

## 快速运行

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m truckpart_rank_norm.cli demo
PYTHONPATH=src python3 -m truckpart_rank_norm.cli bench --items 400
PYTHONPATH=src python3 -m truckpart_rank_norm.cli fault-replay
PYTHONPATH=src python3 -m truckpart_rank_norm.cli batch-replay
PYTHONPATH=src python3 -m truckpart_rank_norm.cli serve --host 0.0.0.0 --port 8000
```

## Optional Docker Compose Deployment

Single `app` service container (no external databases or message brokers; maps host `18376` -> `8000`):

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18376/healthz
docker compose down --remove-orphans -v
```
