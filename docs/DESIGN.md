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
| 混长序列动态拼批推理 | 短样本受长样本补零或批统计污染 | 推理期锁定单样本归一化统计并在每层传播有效掩码 | `src/sugar_pan_feats/seedpan_batch_packer/service.py` | `tests/test_seedpan_batch_packer.py::TestSeedpanBatchPacker::test_batch_invariance_single_vs_mixed_padded_batch` |
| 并发换版写入冲突 | 旧版本提交静默覆盖高版本契约 | SQLite WAL `BEGIN IMMEDIATE` 校验 `expected_version` 并拒绝过期版本 | `src/sugar_pan_feats/sugar_contract_vault/service.py` | `tests/test_sugar_contract_vault.py::TestSugarContractVault::test_stale_expected_version_rejected_with_conflict` |
| 离线极度失衡或空分桶分布 | 空分桶或零正样本切片触发 `0/0` 崩溃 | 空桶与零正样本切片显式隔离标注状态码，禁止除零与静默伪高分 | `src/sugar_pan_feats/crystal_drift_probe/service.py` | `tests/test_crystal_drift_probe.py::TestCrystalDriftProbe::test_empty_bucket_and_zero_positive_slice_isolation` |

## 4. 核心一致性与工程不变式
- **版本单调与失效广播一致性**：`sugar_contract_vault` 每次发布或回滚均产生严格单调递增的整数版本号及确定性 `config_hash`，并同步广播至 `brix_schema_bridge`、`refract_outage_mux` 与 `pan_feat_audit`，杜绝跨版本缓存混用。
- **时点因果与批不变性**：历史时刻特征仅依赖截止时间前已到达数据；单条序列独立推理与混入任意长度填充批次的结果偏差严格控制在 `1e-6` 以内。
- **不可写路径降级自保**：当持久化 SQLite 路径无写权限或父路径被常规文件阻塞时，存储层自动降级为线程安全内存账本并记录降级状态，服务仍可正常响应且保留全部并发控制与审计语义。

## 5. 当前范围与运行边界
- 全栈基于 Python 3.11 标准库实现，无任何第三方运行时包或外网模型权重依赖，原生兼容 `linux/arm64` 与 `linux/amd64`。
- 已知非目标范围：不包含硬件 PLC Modbus/OPC-UA 现场总线直连驱动，也不包含多节点分布式共识集群协议。
