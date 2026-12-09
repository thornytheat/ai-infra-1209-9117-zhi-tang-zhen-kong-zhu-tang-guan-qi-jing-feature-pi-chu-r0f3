# 制糖真空煮糖罐起晶推荐特征版本兼容与过饱和兜底引擎 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（线上特征版本兼容与兜底）
- 工程定位：面向制糖煮糖工段的纯 Python 3.11 标准库特征工程、契约版本管控与在线推理服务，整合 SQLite WAL 版本台账与哈希链追溯记录，实现多代传感器契约平滑适配与折射仪断流三级兜底。
- 目标场景：糖厂煮糖工在真空煮糖罐浓缩阶段判定起晶（Seeding）时机时，面对跨代 PLC/传感协议升级、在线折射仪结垢断流以及滞后数小时才回传的伪晶显微/分蜜化验结果，确保特征帧零未来泄密、数值稳定且可追溯。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `pan_stream_guard` | 按截止时间戳做时点特征组装并隔离未来化验 | `POST /api/frames/process` | `src/sugar_pan_feats/pan_stream_guard/service.py` | `tests/test_pan_stream_guard.py` |
| `brix_schema_bridge` | 多代特征契约转换、血缘环检测与哈希缓存 | `POST /api/schema/check-dag` | `src/sugar_pan_feats/brix_schema_bridge/service.py` | `tests/test_brix_schema_bridge.py` |
| `supersat_welford_stat` | 单趟 Welford 方差归约与通道标准化 | `CLI demo` / `pipeline` | `src/sugar_pan_feats/supersat_welford_stat/service.py` | `tests/test_supersat_welford_stat.py` |
| `refract_outage_mux` | 折射仪断流三级降级复用与原因码输出 | `POST /api/frames/process` | `src/sugar_pan_feats/refract_outage_mux/service.py` | `tests/test_refract_outage_mux.py` |
| `seedpan_batch_packer` | 批不变性序列打包、温度校准与分布外拒识 | `POST /api/frames/process` | `src/sugar_pan_feats/seedpan_batch_packer/service.py` | `tests/test_seedpan_batch_packer.py` |
| `microbatch_framer` | 变长跨代微批幂等入库、占位清洗、按罐重排、规范帧规划与混批/分罐路由裁决、压测与对抗回放 | `POST /api/microbatches/ingest` / `cli run|bench|fuzz|fault-replay` | `src/sugar_pan_feats/microbatch_framer/service.py` | `tests/test_microbatch_framer.py` |
| `sugar_contract_vault` | 乐观锁契约换版、回滚与配置哈希广播失效 | `POST /api/contracts/publish` | `src/sugar_pan_feats/sugar_contract_vault/service.py` | `tests/test_sugar_contract_vault.py` |
| `pan_feat_audit` | SHA-256 哈希链溯源、篡改校验与原子快照导出 | `GET /api/audit/verify` | `src/sugar_pan_feats/pan_feat_audit/service.py` | `tests/test_pan_feat_audit.py` |
| `crystal_drift_probe` | 离线 PSI/KS 漂移与空分桶/零正样本切片评测 | `POST /api/drift/evaluate` | `src/sugar_pan_feats/crystal_drift_probe/service.py` | `tests/test_crystal_drift_probe.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 伪晶/分蜜化验滞后回传 | 未来化验标签泄露至历史起晶特征帧 | 双时间戳裁剪，仅放行 `available_ts <= cutoff` 的已公开化验 | `src/sugar_pan_feats/pan_stream_guard/service.py` | `tests/test_pan_stream_guard.py::TestPanStreamGuard::test_future_lab_modification_keeps_historical_frame_unchanged` |
| 衍生特征血缘自引用成环 | 拓扑排序死循环或栈溢出 | 三色 DFS 环检测并在发现环路径时直接抛出明确异常 | `src/sugar_pan_feats/brix_schema_bridge/service.py` | `tests/test_brix_schema_bridge.py::TestBrixSchemaBridge::test_cycle_detection_returns_exact_cycle_path` |
| 大偏置与常量特征通道标准化 | `E[x^2]-E[x]^2` 负方差或零方差除零 | 单趟 Chan-Welford 在线更新，且 `eps` 置于开方根内 | `src/sugar_pan_feats/supersat_welford_stat/service.py` | `tests/test_supersat_welford_stat.py::TestSupersatWelfordStat::test_large_offset_and_zero_variance_stability` |
| 折射仪结垢断流与契约换版 | 陈旧基线缓存复用或直接报空崩溃 | 实时->滑窗->罐型基线三级切换，缓存按 `config_hash` 键隔离并广播失效 | `src/sugar_pan_feats/refract_outage_mux/service.py` | `tests/test_refract_outage_mux.py::TestRefractOutageMux::test_config_hash_invalidation_clears_stale_baseline_cache` |
| 混长序列动态拼批推理 | 短样本受长样本补零或批统计污染 | 推理期锁定单样本归一化统计并在每层传播有效掩码；紧凑核与稠密掩码核逐位等价 | `src/sugar_pan_feats/seedpan_batch_packer/service.py` | `tests/test_seedpan_batch_packer.py::TestSeedpanBatchPacker::test_batch_invariance_single_vs_mixed_padded_batch`、`tests/test_microbatch_framer.py::TestPackerCompactDenseParity` |
| 跨代报文混在变长微批、同罐乱序切批与重试 | 切批/到达顺序改变成帧；重试产生重复帧；空占位与哨兵扭曲过饱和 | 事件按 `(pan_id,event_ts,event_key)` 去重并按罐时序重排；批次台账 `batch_id+content_hash` 幂等；`pan_frame_registry` 缓存规范帧；占位/哨兵入桥前剥离并分级兜底；路由在分罐独跑与长度分桶混批间自适应 | `src/sugar_pan_feats/microbatch_framer/service.py`、`src/sugar_pan_feats/sugar_wal_store.py` | `tests/test_microbatch_framer.py::TestPartitionInvariance`、`TestMicrobatchIdempotency`、`TestPlaceholderSanitizer`、`TestFuzzAndFaultCorpus` |
| 大批量成帧吞吐与峰值内存不达标 | 一次性稠密 `B×L×D` 填充张量与逐帧 SQLite 事务放大开销 | 无填充紧凑评分核（公式与运算顺序不变）、血缘检查结构缓存、每桶一次哈希链/帧台账批量事务、长度分桶；`cli bench` 以分罐独跑为基线、稠密混批为内存基线给出 ≥1.20x / ≤0.90 门槛 | `src/sugar_pan_feats/microbatch_framer/bench.py`、`src/sugar_pan_feats/seedpan_batch_packer/service.py`、`src/sugar_pan_feats/pan_feat_audit/service.py` | `tests/test_microbatch_framer.py::TestBenchmarkHarnessSmoke`；`PYTHONPATH=src python3 -m sugar_pan_feats.cli bench` |
| 并发换版写入冲突 | 旧版本提交静默覆盖高版本契约 | SQLite WAL `BEGIN IMMEDIATE` 校验 `expected_version` 并拒绝过期版本 | `src/sugar_pan_feats/sugar_contract_vault/service.py` | `tests/test_sugar_contract_vault.py::TestSugarContractVault::test_stale_expected_version_rejected_with_conflict` |
| 离线极度失衡或空分桶分布 | 空分桶或零正样本切片触发 `0/0` 崩溃 | 空桶与零正样本切片显式隔离标注状态码，禁止除零与静默伪高分 | `src/sugar_pan_feats/crystal_drift_probe/service.py` | `tests/test_crystal_drift_probe.py::TestCrystalDriftProbe::test_empty_bucket_and_zero_positive_slice_isolation` |

## 4. 核心一致性与工程不变式
- **版本单调与失效广播一致性**：`sugar_contract_vault` 每次发布或回滚均产生严格单调递增的整数版本号及确定性 `config_hash`，并同步广播至 `brix_schema_bridge`、`refract_outage_mux` 与 `pan_feat_audit`，杜绝跨版本缓存混用。
- **时点因果与批不变性**：历史时刻特征仅依赖截止时间前已到达数据；单条序列独立推理与混入任意长度填充批次的结果偏差严格控制在 `1e-6` 以内。
- **微批分区/重试不变性**：同一罐报文无论被切成多少变长微批、以何种顺序到达或随重试重复投递，按罐时序重排并经同一成帧入口得到的规范帧 `frame_id`、v3 特征与预测逐位一致（fuzz 实测最大偏差 `0.0`）；同一 `batch_id` 同内容重试只回放已登记帧，不新增 `FRM-MB-*` 哈希链条目，同 ID 异内容以 `MICROBATCH_CONTENT_CONFLICT` 拒绝。
- **不可写路径降级自保**：当持久化 SQLite 路径无写权限或父路径被常规文件阻塞时，存储层自动降级为线程安全内存账本并记录降级状态，服务仍可正常响应且保留全部并发控制与审计语义。

## 5. 当前范围与运行边界
- 全栈基于 Python 3.11 标准库实现，无任何第三方运行时包或外网模型权重依赖，原生兼容 `linux/arm64` 与 `linux/amd64`。
- 已知非目标范围：不包含硬件 PLC Modbus/OPC-UA 现场总线直连驱动，也不包含多节点分布式共识集群协议。
