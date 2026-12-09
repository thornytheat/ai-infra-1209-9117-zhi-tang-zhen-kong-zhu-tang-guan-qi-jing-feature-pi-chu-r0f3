# 制糖真空煮糖罐起晶推荐特征契约与数值规范 (`SPEC.md`)

## 1. 规范化特征帧结构 (`v3`)

| 字段名 | 类型 | 单位 / 量纲 | 物理有效范围 | 说明 |
|---|---|---|---|---|
| `massecuite_brix_bx` | `float` | `°Bx` (%) | `[35.0, 96.0]` | 糖膏折光锤度（可由折射仪或三级兜底输出） |
| `apparent_purity_pct` | `float` | `%` | `[40.0, 99.9]` | 糖膏视纯度 |
| `vacuum_kpa` | `float` | `kPa` (真空度) | `[40.0, 98.0]` | 真空煮糖罐表征真空度 |
| `massecuite_temp_c` | `float` | `°C` | `[45.0, 95.0]` | 糖膏中心温度 |
| `conductivity_ms_cm` | `float` | `mS/cm` | `[0.05, 18.0]` | 糖膏电导率 |
| `supersat_ratio` | `float` | 无量纲 | `[0.70, 1.85]` | 过饱和系数 $S = \frac{Bx / (100 - Bx)}{Sol(T) \cdot K_{purity}}$ |
| `seed_slurry_dose_ml` | `float` | `mL` | `[0.0, 2500.0]` | 计划/当前晶种浆投加量 |
| `agitator_load_ratio` | `float` | `[0.0, 1.5]` | `[0.0, 1.5]` | 搅拌机电流负载比 |
| `crystal_nucleation_index` | `float` | 无量纲 | `[0.0, 3.0]` | 综合过饱和与电导/搅拌阻力的成核指数 |

## 2. 跨代特征契约映射规则 (`v1 -> v2 -> v3`)
- `v1` -> `v2`：
  - 折光率 `refract_index` ($n_D^{20}$) 按蔗糖折射多项式映射为 `brix_pct`：$Bx = 573.2 \cdot (n_D^{20} - 1.33299)$（当已存在 `brix_raw` 时直接校准取用）。
  - 汞柱真空 `pan_vac_mmhg` 按 `1 mmHg = 0.133322 kPa` 转为 `vac_kpa`。
  - 华氏温度 `temp_f` 按 $(F - 32) \times 5/9$ 转为 `temp_c`。
  - 电导率 `cond_us_cm` 除以 `1000.0` 转为 `cond_ms`。
  - 搅拌电机电流 `motor_amps / rated_amps` 映射为 `torque_pct`。
- `v2` -> `v3`：
  - 统一字段名并基于糖膏温度 `massecuite_temp_c` 与 `apparent_purity_pct` 计算平衡溶解度 $Sol(T)$（Vavrinecz 蔗糖溶解度四次多项式）与杂质饱和系数 $K_{purity}$，输出 `supersat_ratio` 与 `crystal_nucleation_index`。

## 3. 数值容限与不变式约定
- **Welford 归约精度**：相对 `decimal.Decimal` 高精度参考结果，均值与方差误差 `< 1e-9`；当方差为 `0.0` 时，`std = sqrt(0.0 + eps)` 且标准分数输出严格为有限值 `0.0`。
- **批不变性容限**：同一序列样本在 `batch=1` 独立推理与混合长度补零批 `batch=N` 中对应索引输出的绝对最大偏差 `< 1e-6`。
- **温度校准与 OOD 拒识**：校准温度 $T > 0$；当 Helmholtz 自由能 $E(x) = -T \log \sum_k \exp(z_k / T)$ 超过阈值 `ood_energy_threshold` 或标准化 L2 范数超过 `ood_distance_threshold` 时，强制输出 `OOD_HELMHOLTZ_REJECTED`。

## 4. 退化原因码表
- `PIT_CLEAN` / `PIT_FUTURE_LAB_REJECTED` / `PIT_FUTURE_TELEMETRY_DROPPED`
- `REFRACT_LIVE_OK` / `REFRACT_DROPOUT_ZERO` / `REFRACT_SPIKE_OUT_OF_RANGE` / `REFRACT_STALE_HEARTBEAT` / `REFRACT_TIER2_WINDOW_RECOVERY` / `REFRACT_TIER3_BASELINE_FALLBACK` / `REFRACT_TIER4_EMERGENCY_FLOOR`
- `IN_DISTRIBUTION` / `OOD_HELMHOLTZ_REJECTED` / `EMPTY_SEQUENCE_MASKED`
- `DRIFT_OK` / `DRIFT_MODERATE` / `DRIFT_SEVERE` / `BUCKET_EMPTY_REF` / `BUCKET_EMPTY_CUR` / `BUCKET_BOTH_EMPTY` / `SLICE_NO_POSITIVES` / `SLICE_EMPTY`

## 5. 变长跨代微批拼批契约 (`microbatch_framer`)

### 5.1 微批信封
- 输入载荷为 `{"batches": [MicroBatch, ...]}`（或 `{"micro_batches": [...]}`、裸批次列表、单批 `{"batch_id": ..., "messages": [...]}`）。
- `MicroBatch`：`batch_id`（缺失时由内容哈希派生 `MB-AUTO-<hash16>`）、可选信封级 `schema_generation/pan_id/pan_type/brix_band`、`messages`（变长原始报文，允许逐条 `pan_id/pan_type/schema_generation/event_ts/event_id` 覆盖信封默认值）、可选 `lab_assays`。
- 事件去重键：显式 `event_id/message_id` 时为 `<pan_id>::<event_id>`；否则为 `<pan_id>::sha256(canonical([pan_id,event_ts,generation,有序测量字段]))[:24]`。
- 批次内容哈希：`sha256(canonical_json(整个批次对象))`；同一 `batch_id` 重试且哈希一致记为 `MB_BATCH_DUPLICATE_REPLAY`（`replay_count` 递增），哈希不一致抛出 `MicroBatchConflictError`（HTTP 映射 409 `MICROBATCH_CONTENT_CONFLICT`）。

### 5.2 占位与跨代清洗
- 占位词表（大小写/空白不敏感）：`""`、`null`、`none`、`nil`、`nan`、`na`、`n/a`、`--`、`-`、`?`、`占位`、`缺失`、`空` 等；数值哨兵 `±999/±9999/±99999/±999999`；非有限浮点。命中即从测量字段中移除并分别输出 `MB_PLACEHOLDER_NULL_STRIPPED` / `MB_PLACEHOLDER_TOKEN_STRIPPED` / `MB_PLACEHOLDER_SENTINEL_STRIPPED` / `MB_PLACEHOLDER_NONFINITE_STRIPPED` / `MB_UNPARSEABLE_VALUE_STRIPPED`。
- 数值字符串（如 `"80.25"`）按浮点回收；布尔标志（`refract_ok`）保留。
- 缺失纯度（无 `apparent_purity_pct/purity_pct/sucrose_pol`）或温度（无 `massecuite_temp_c/temp_c/temp_f`）时，按 `pan_type` + `brix_band` 政策基线补 `purity_pct/temp_c`，输出 `MB_PURITY_BASELINE_FALLBACK` / `MB_TEMP_BASELINE_FALLBACK`；锤度缺失/失效仍由 `refract_outage_mux` 三级兜底并携带 `REFRACT_TIER*` 码。
- 每条报文按自身 `schema_generation` 经 `brix_schema_bridge` 映射到 v3（行内 `_schema_generation` 标记不进入契约指纹），跨代混装计数 `MB_CROSSGEN_PER_MESSAGE`。

### 5.3 按罐重排与确定性成帧
- 所有事件落 `pan_micro_event`（`PRIMARY KEY(event_key)` + `(pan_id,event_epoch)` 索引），成帧前按 `(event_epoch, event_key)` 排序；切批方式、批次到达顺序与重试次数不影响帧集合。
- 默认 `checkpoint_mode=pan_run`：每罐一个规范帧，`frame_id = FRM-MB-<pan_id>-<compact(last_event_ts)>`，截止时间取该罐最晚事件，守卫窗口扩展到覆盖整段连续运行（等价单罐连续基线）。
- 可选 `--cadence-seconds` 窗口模式：按节拍生成截止点，守卫窗口取 `window_seconds`（默认政策 900s），产出多检查点帧。
- 规范帧仍由既有 `SugarPanEngine.process_frames` -> `SeedpanBatchPackerService.score_samples` 产出，保证批不变性容限 `< 1e-6`。

### 5.4 幂等与可复核
- `pan_frame_registry(frame_id PRIMARY KEY)` 保存完整帧结果 JSON、`frame_digest`、审计 `seq_no/record_hash` 与贡献批次；重复赛季提交全部命中缓存（`MB_FRAME_REPLAY_CACHED`），不调用成帧、不追加哈希链。
- 新帧经 SHA-256 哈希链落账（混批路径每桶一个 `BEGIN IMMEDIATE` 批量事务，链结构与逐条落账完全一致）；报告含 `audit_verification`，可经 `cli audit-verify` 与 `audit-export` 复核。

### 5.5 路由裁决与性能门槛
- `routing=auto|mixed|pan_isolated`：`auto` 在帧数 ≤ 8 时选 `MB_ROUTING_PAN_ISOLATED`（每帧一次既有入口调用，罐区隔离最严格），否则选 `MB_ROUTING_MIXED_LENGTH_BUCKETS`（默认桶 512）。
- 性能契约（`cli bench`，固定种子 `20261209`，默认 5000 帧 × 均值 5 步、吞吐 min-of-6；内存为独立干净单遍子进程测量）：`throughput_speedup_compact_vs_pan_isolated >= 1.20`；`tracemalloc_peak_ratio_compact_vs_dense <= 0.90` 且 `peak_rss_ratio_compact_vs_dense <= 0.90`；`--strict` 任一门槛不达标退出码 2。参考实测：提速约 1.38x（中位数约 1.34x），`tracemalloc` 比约 0.59，RSS 比约 0.74。
