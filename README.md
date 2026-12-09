> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 制糖真空煮糖罐起晶推荐特征版本兼容与过饱和兜底引擎 (`sugar_pan_feats`)

面向糖厂煮糖工段的纯 Python 3.11 标准库特征工程与在线推理引擎。系统围绕真空煮糖罐起晶（Seeding）推荐场景，解决五大核心工程问题：

1. **时点防穿越组装**：严格按观测截止时间窗口过滤流式传感器与化验标签，拦截延迟发布的未来伪晶显微复检结果与分蜜得率化验，防止训练/在线评估时产生时间穿越。
2. **多代过饱和契约兼容与环检测**：支持 `v1`、`v2`、`v3` 三代糖膏锤度/真空度/电导率/过饱和度特征定义平滑转换，并在衍生特征血缘图上执行拓扑环检测与基于 `config_hash` 的缓存失效。
3. **数值稳健标准化与断流三级兜底**：采用单趟 Welford 在线归约消除大常数偏移抵消与零方差除零风险；当在线折射仪因结垢或断线失效时，自动按“实时传感器 -> 同罐近期滑窗 -> 罐型历史基线 -> 安全保底值”三级降级并输出原因码。
4. **批不变性打包、乐观锁换版与可审计链路**：确保动态序列批处理（`batch=1` 与混合填充批次）推理结果严格一致，结合 Helmholtz 自由能分布外拒识、SQLite WAL `BEGIN IMMEDIATE` 乐观锁版本管控、SHA-256 哈希链审计与离线 PSI/KS/空分桶漂移探测。
5. **榨季变长微批混拼成帧与吞吐/隔离裁决**：`microbatch_framer` 接收老式折光仪（v1）与新罐锤度表（v3）跨代混装的变长微批，清洗空占位/网关哨兵并按罐重排去重；乱序切批与重试均可复现“单罐连续运行”基线（容差 `1e-6`，实测逐位一致），同一微批重试不新增重复帧；路由裁决在 `pan_isolated`（分罐独跑）与 `mixed`（长度分桶混批 + 紧凑核 + 批量哈希链落账）之间自适应。默认压测形态（固定种子 5000 帧 × 均值 5 步、min-of-6）下，成帧吞吐相对分罐独跑约 **1.38x**（中位数约 1.34x，门槛 1.20x），成帧相位 `tracemalloc` 峰值分配比约 **0.59**、干净单遍子进程 RSS 高水位比约 **0.74**（内存门槛均为 ≤0.90）。

## 快速开始

### 运行单元测试（纯标准库，零第三方依赖）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 运行 CLI 演示与退化场景

```bash
# 正常起晶特征帧与推荐演示
PYTHONPATH=src python3 -m sugar_pan_feats.cli demo

# 脏数据退化演示（未来化验拦截 + 折射仪断流三级兜底 + OOD 拒识）
PYTHONPATH=src python3 -m sugar_pan_feats.cli degraded

# 离线 PSI/KS 与空分桶漂移探测
PYTHONPATH=src python3 -m sugar_pan_feats.cli drift

# 榨季变长跨代微批：乱序混批成帧（含空占位清洗、按罐重排、幂等重试）
PYTHONPATH=src python3 -m sugar_pan_feats.cli --db-path /tmp/pan_mb.sqlite \
  run --input microbatch_season.json --routing auto --output /tmp/microbatch_frames.json
# 同一微批再次提交（或 HTTP POST 同一载荷）：frames_replayed=4、frames_fresh=0，不新增重复帧/审计链条目

# 压测：混批紧凑核 vs 分罐独跑 的吞吐与峰值内存裁决（默认严格门槛：提速>=1.20、峰值内存比<=0.90）
PYTHONPATH=src python3 -m sugar_pan_feats.cli bench
# 自定义规模 / 仅输出报告：
PYTHONPATH=src python3 -m sugar_pan_feats.cli bench --pans 4000 --events-per-pan 6 --repeats 4 --output bench.json

# 对抗验证：随机乱序切批 + 重试 + 占位风暴 + 跨代混装不变量
PYTHONPATH=src python3 -m sugar_pan_feats.cli fuzz --iterations 8
# 固定故障语料回放（10 个用例：幂等/等价/占位/冲突/未来化验/快照复核）
PYTHONPATH=src python3 -m sugar_pan_feats.cli fault-replay

# 校验哈希链并导出原子快照
PYTHONPATH=src python3 -m sugar_pan_feats.cli audit-verify
```

### 启动 HTTP JSON 服务

```bash
PYTHONPATH=src python3 -m sugar_pan_feats.server --host 0.0.0.0 --port 8000
```

Docker Compose 一键启动（宿主机映射端口 `22117`）：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:22117/healthz
```

## 目录结构

- `src/sugar_pan_feats/`：纯标准库核心包，含 `sugar_wal_store.py`、`pipeline.py`、`cli.py`、`server.py` 及 9 个独立领域子包（新增 `microbatch_framer/`：变长跨代微批幂等入库、占位清洗、按罐重排、确定性成帧规划与混批/分罐路由裁决，附 `bench.py` 压测与 `fuzz.py` 对抗回放）。
- `configs/`：真空煮糖工艺策略 `vacuum_pan_policy.json` 与初始契约种子 `brix_contract_seed.json`。
- `sample_data/`：包含正常特征流、折射仪断流脏流、离线漂移基准测试数据集，以及 `microbatch_season.json`（跨代混装、乱序、含空占位的榨季微批样例）。
- `docs/`：`DESIGN.md`（架构与防错设计）与 `SPEC.md`（数据契约与数值容限规范）。
- `tests/`：9 个模块独立单元测试文件与 1 个端到端集成测试文件（含 `test_microbatch_framer.py` 16 个用例）。

## 微批混拼成帧的一致性与性能契约

- **分区/乱序不变**：微批按 `(pan_id, event_ts, event_key)` 去重落库，成帧前按罐与时序重排；同一批报文无论如何切批、乱序到达或随重试重复投递，产出的 `frame_id`、v3 特征与预测逐位一致（`compare_frame_maps(tol=1e-6)`，fuzz 实测最大偏差 `0.0`）。
- **重试幂等**：`pan_microbatch_ledger` 以 `batch_id` 为主键并校验 `content_hash`（同 ID 不同内容返回 `MICROBATCH_CONTENT_CONFLICT`）；`pan_frame_registry` 以 `frame_id` 缓存完整帧结果与审计锚点。重复提交只回放缓存帧，不向 SHA-256 哈希链追加重复帧。
- **占位不污染过饱和**：`None`/空串/`NA`/`--`/`null`/`NaN`/网关哨兵（`-999` 等）在入桥前剥离并记录 `MB_PLACEHOLDER_*` 原因码；缺失锤度交由既有三级折射仪兜底，缺失纯度/温度按罐型-波段政策基线补位并输出 `MB_PURITY_BASELINE_FALLBACK`/`MB_TEMP_BASELINE_FALLBACK`。
- **吞吐/内存裁决**：`routing=auto` 时小批量（≤8 帧）走 `pan_isolated`（每罐一次既有入口调用，隔离最彻底）；大批量走 `mixed` 长度分桶（默认 512 帧/桶），启用无稠密填充张量的紧凑评分核（与旧稠密核逐位等价，见 `TestPackerCompactDenseParity`）、血缘检查结构缓存与每桶一次的哈希链/帧台账批量事务。`bench` 默认在固定种子的 5000 帧 × 均值 5 步、min-of-6 工作负载下：吞吐相对分罐独跑约 **1.38x**（中位数约 1.34x，门槛 1.20x）；紧凑混批相对一次性稠密填充批的成帧相位 `tracemalloc` 峰值比约 **0.59**、干净单遍子进程 RSS 高水位比约 **0.74**（门槛均为 ≤0.90）；`--strict` 任一门槛不达标退出码 2。
