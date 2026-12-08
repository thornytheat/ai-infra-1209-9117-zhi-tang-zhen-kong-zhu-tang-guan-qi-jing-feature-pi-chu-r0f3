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
