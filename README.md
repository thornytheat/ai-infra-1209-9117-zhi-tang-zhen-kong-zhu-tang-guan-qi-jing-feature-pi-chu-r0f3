> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 制糖真空煮糖罐起晶推荐特征版本兼容与过饱和兜底引擎 (`sugar_pan_feats`)

面向糖厂煮糖工段的纯 Python 3.11 标准库特征工程与在线推理引擎。系统围绕真空煮糖罐起晶（Seeding）推荐场景，解决四大核心工程问题：

1. **时点防穿越组装**：严格按观测截止时间窗口过滤流式传感器与化验标签，拦截延迟发布的未来伪晶显微复检结果与分蜜得率化验，防止训练/在线评估时产生时间穿越。
2. **多代过饱和契约兼容与环检测**：支持 `v1`、`v2`、`v3` 三代糖膏锤度/真空度/电导率/过饱和度特征定义平滑转换，并在衍生特征血缘图上执行拓扑环检测与基于 `config_hash` 的缓存失效。
3. **数值稳健标准化与断流三级兜底**：采用单趟 Welford 在线归约消除大常数偏移抵消与零方差除零风险；当在线折射仪因结垢或断线失效时，自动按“实时传感器 -> 同罐近期滑窗 -> 罐型历史基线 -> 安全保底值”三级降级并输出原因码。
4. **批不变性打包、乐观锁换版与可审计链路**：确保动态序列批处理（`batch=1` 与混合填充批次）推理结果严格一致，结合 Helmholtz 自由能分布外拒识、SQLite WAL `BEGIN IMMEDIATE` 乐观锁版本管控、SHA-256 哈希链审计与离线 PSI/KS/空分桶漂移探测。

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

- `src/sugar_pan_feats/`：纯标准库核心包，含 `sugar_wal_store.py`、`pipeline.py`、`cli.py`、`server.py` 及 8 个独立领域子包。
- `configs/`：真空煮糖工艺策略 `vacuum_pan_policy.json` 与初始契约种子 `brix_contract_seed.json`。
- `sample_data/`：包含正常特征流、折射仪断流脏流及离线漂移基准测试数据集。
- `docs/`：`DESIGN.md`（架构与防错设计）与 `SPEC.md`（数据契约与数值容限规范）。
- `tests/`：8 个模块独立单元测试文件与 1 个端到端集成测试文件。
