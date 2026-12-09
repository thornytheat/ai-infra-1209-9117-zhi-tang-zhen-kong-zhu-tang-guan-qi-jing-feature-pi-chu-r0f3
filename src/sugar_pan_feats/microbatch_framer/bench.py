"""Large micro-batch framing benchmark.

Compares the system's adjudicated strategies on one deterministic,
cross-generation, variable-length micro-batch season:

* ``pan_isolated``  -- one existing-entry call per pan frame (the
  "分罐独跑" baseline; numerically safe but call/transaction overhead bound).
* ``mixed_dense``   -- one giant dense padded pack through the legacy
  ``pack_batch`` + mask scoring path (peak-memory baseline).
* ``mixed_compact`` -- length-bucketed mixed batches, allocation-light compact
  kernel and one batched hash-chain transaction per bucket (the shipped
  adjudication).

Each strategy runs in a forked child so ``ru_maxrss`` is measured
independently; a pipe returns the JSON-serializable metrics.  Targets from the
task contract: throughput >= 1.20x the pan-isolated baseline and peak RSS <=
0.90x the dense mixed baseline.
"""

from __future__ import annotations

import json
import os
import pickle
import random
import resource
import tempfile
import time
import tracemalloc
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contracts import BenchmarkReport, StrategyMetrics

THROUGHPUT_SPEEDUP_MIN = 1.20
PEAK_MEMORY_RATIO_MAX = 0.90

PAN_TYPES: tuple[str, ...] = (
    "A_MASSECUITE",
    "B_MASSECUITE",
    "C_MASSECUITE",
    "REFINERY_WHITE",
)
PAN_BASE_BRIX: dict[str, float] = {
    "A_MASSECUITE": 79.6,
    "B_MASSECUITE": 81.6,
    "C_MASSECUITE": 84.7,
    "REFINERY_WHITE": 77.7,
}

PLACEHOLDER_CHOICES: tuple[Any, ...] = (None, "", "--", "NA", "-999", -999.0, "null", "  ")


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_season_batches(
    *,
    pans: int = 3000,
    events_per_pan: int = 8,
    seed: int = 20261209,
    chunk_min: int = 4,
    chunk_max: int = 9,
    placeholder_rate: float = 0.05,
    mixed_generation_rate: float = 0.25,
    merge_rate: float = 0.35,
    length_jitter: float = 0.55,
    shuffle: bool = True,
) -> list[dict[str, Any]]:
    """Build a shuffled, retry-shaped? no retries here -- micro-batch season.

    ``events_per_pan`` is the mean window length; per-pan lengths vary
    (``length_jitter``) like real sampling cadence so dense padding waste is
    representative of variable-length micro-batches.
    """
    rng = random.Random(seed)
    start_epoch = datetime(2026, 12, 9, 7, 0, 0, tzinfo=timezone.utc).timestamp()
    chunks: list[list[dict[str, Any]]] = []
    batch_seq = 0

    for p in range(pans):
        pan_id = f"PAN-SEASON-{p:04d}"
        pan_type = PAN_TYPES[p % len(PAN_TYPES)]
        brix_band = ("low", "mid", "high")[(p // len(PAN_TYPES)) % 3]
        home_generation = ("v1", "v2", "v3")[p % 3]
        base_bx = PAN_BASE_BRIX[pan_type] + rng.uniform(-0.5, 0.5)
        n_events = max(3, int(round(events_per_pan * rng.uniform(1.0 - length_jitter, 1.0 + length_jitter))))
        events: list[dict[str, Any]] = []

        for i in range(n_events):
            event_ts = _iso(start_epoch + p * 37 + i * 90)
            bx = round(base_bx + 0.18 * i + rng.uniform(-0.12, 0.12), 4)
            generation = home_generation
            if rng.random() < mixed_generation_rate:
                generation = rng.choice(("v1", "v2", "v3"))

            inject_placeholder = rng.random() < placeholder_rate
            if generation == "v1":
                nd = round(1.33299 + bx / 573.2 + rng.uniform(-0.00004, 0.00004), 5)
                msg: dict[str, Any] = {
                    "event_ts": event_ts,
                    "pan_id": pan_id,
                    "pan_type": pan_type,
                    "brix_band": brix_band,
                    "schema_generation": "v1",
                    "refract_index": nd,
                    "sucrose_pol": round(bx * (0.82 + rng.uniform(-0.02, 0.02)), 2),
                    "pan_vac_mmhg": round(628.0 + i * 0.8 + rng.uniform(-2, 2), 1),
                    "temp_f": round((66.5 + 0.12 * i) * 9 / 5 + 32 + rng.uniform(-0.2, 0.2), 2),
                    "cond_us_cm": round(2350.0 - 38.0 * i + rng.uniform(-20, 20), 1),
                    "motor_amps": round(41.0 + 0.55 * i + rng.uniform(-1, 1), 2),
                    "rated_amps": 70.0,
                    "seed_grams": 540.0,
                    "refract_ok": True,
                }
                ph_field = rng.choice(["refract_index", "pan_vac_mmhg", "temp_f", "cond_us_cm", "motor_amps"])
            elif generation == "v2":
                msg = {
                    "event_ts": event_ts,
                    "pan_id": pan_id,
                    "pan_type": pan_type,
                    "brix_band": brix_band,
                    "schema_generation": "v2",
                    "brix_pct": bx,
                    "purity_pct": round(
                        {"A_MASSECUITE": 85.8, "B_MASSECUITE": 72.5, "C_MASSECUITE": 59.8, "REFINERY_WHITE": 97.9}[pan_type]
                        + rng.uniform(-0.6, 0.6),
                        2,
                    ),
                    "vac_kpa": round(84.3 + rng.uniform(-0.8, 0.8), 2),
                    "temp_c": round(66.8 + 0.1 * i + rng.uniform(-0.2, 0.2), 2),
                    "cond_ms": round(2.35 - 0.03 * i + rng.uniform(-0.05, 0.05), 3),
                    "torque_pct": round(0.62 + 0.004 * i + rng.uniform(-0.02, 0.02), 4),
                    "seed_dose_ml": 520.0,
                    "refract_ok": True,
                }
                ph_field = rng.choice(["brix_pct", "purity_pct", "vac_kpa", "temp_c", "cond_ms", "torque_pct"])
            else:
                msg = {
                    "event_ts": event_ts,
                    "pan_id": pan_id,
                    "pan_type": pan_type,
                    "brix_band": brix_band,
                    "schema_generation": "v3",
                    "massecuite_brix_bx": bx,
                    "apparent_purity_pct": round(
                        {"A_MASSECUITE": 85.8, "B_MASSECUITE": 72.5, "C_MASSECUITE": 59.8, "REFINERY_WHITE": 97.9}[pan_type]
                        + rng.uniform(-0.6, 0.6),
                        2,
                    ),
                    "vacuum_kpa": round(84.3 + rng.uniform(-0.8, 0.8), 2),
                    "massecuite_temp_c": round(66.8 + 0.1 * i + rng.uniform(-0.2, 0.2), 2),
                    "conductivity_ms_cm": round(2.35 - 0.03 * i + rng.uniform(-0.05, 0.05), 3),
                    "supersat_ratio": round(1.18 + 0.008 * i + rng.uniform(-0.01, 0.01), 4),
                    "agitator_load_ratio": round(0.62 + 0.004 * i + rng.uniform(-0.02, 0.02), 4),
                    "refract_ok": True,
                }
                ph_field = rng.choice(
                    ["massecuite_brix_bx", "apparent_purity_pct", "vacuum_kpa",
                     "massecuite_temp_c", "conductivity_ms_cm", "agitator_load_ratio"]
                )

            if inject_placeholder:
                msg[ph_field] = rng.choice(PLACEHOLDER_CHOICES)
            events.append(msg)

        # Cut this pan's continuous run into variable-length micro-batch chunks.
        pos = 0
        while pos < len(events):
            size = rng.randint(chunk_min, chunk_max)
            chunk_events = events[pos:pos + size]
            pos += size
            envelope = {
                "batch_id": f"MB-SEASON-{seed % 100000:05d}-{batch_seq:06d}",
                "messages": chunk_events,
            }
            batch_seq += 1
            chunks.append([envelope])

    # Merge some adjacent chunks belonging to different pans into one genuinely
    # multi-pan mixed micro-batch (cross-generation messages stay inside).
    merged: list[dict[str, Any]] = []
    i = 0
    flat = [c[0] for c in chunks]
    while i < len(flat):
        env = flat[i]
        if i + 1 < len(flat) and rng.random() < merge_rate:
            nxt = flat[i + 1]
            merged.append(
                {
                    "batch_id": f"MB-MIX-{seed % 100000:05d}-{batch_seq:06d}",
                    "messages": env["messages"] + nxt["messages"],
                }
            )
            batch_seq += 1
            i += 2
        else:
            merged.append(env)
            i += 1

    if shuffle:
        rng.shuffle(merged)
    return merged


def _strategy_kwargs(strategy: str) -> dict[str, Any]:
    if strategy == "pan_isolated":
        # Naive "分罐独跑": one existing-entry call + one audit transaction per
        # pan frame, compact kernel (so scheduling/transaction cost is isolated).
        return {"routing": "pan_isolated", "kernel": "compact", "bulk_audit": False, "bucket_size": 1}
    if strategy == "mixed_dense":
        # Status-quo large batch: one giant dense padded pack + per-frame audit.
        return {"routing": "mixed", "kernel": "dense", "bulk_audit": False, "bucket_size": 10**9}
    if strategy == "mixed_compact":
        # Shipped adjudication: length-bucketed mixed batches + compact kernel +
        # one chained audit transaction per bucket.
        return {"routing": "mixed", "kernel": "compact", "bulk_audit": True, "bucket_size": 512}
    raise ValueError(f"Unknown strategy {strategy}")


def _prepare_engine(params: dict[str, Any], tmp_dir: str) -> tuple[SugarPanEngine, Any, list[dict[str, Any]]]:
    from sugar_pan_feats.pipeline import SugarPanEngine

    batches = generate_season_batches(**params)
    db_path = str(Path(tmp_dir) / "bench.sqlite")
    engine = SugarPanEngine(db_path=db_path)
    framer = engine.microbatch
    raw_batches = framer.coerce_batches(batches)
    framer.ingest_batches(raw_batches)
    streams = framer.load_streams()
    specs = framer.plan_frame_specs(streams)
    return engine, framer, specs


def _cleanup_engine(engine: SugarPanEngine, tmp_dir: str) -> None:
    engine.close()
    try:
        for child in Path(tmp_dir).glob("bench.sqlite-*"):
            child.unlink(missing_ok=True)
        Path(tmp_dir, "bench.sqlite").unlink(missing_ok=True)
        Path(tmp_dir).rmdir()
    except OSError:
        pass


def _run_timing_child(strategy: str, params: dict[str, Any], repeats: int) -> StrategyMetrics:
    strat_kwargs = _strategy_kwargs(strategy)
    frames = params["pans"]  # pan_run planning emits one canonical frame per pan
    samples: list[float] = []

    # Timed repeats run WITHOUT tracemalloc (its allocation hooks would distort
    # throughput); each repeat gets a fresh engine/database.  Best-of-N is the
    # peak-throughput statistic; every sample is exported for review.
    for _ in range(max(1, repeats)):
        tmp_dir = tempfile.mkdtemp(prefix="sugar_bench_")
        engine, framer, specs = _prepare_engine(params, tmp_dir)
        try:
            t0 = time.perf_counter()
            framed = framer.frame_planned_specs(specs, **strat_kwargs)
            elapsed = time.perf_counter() - t0
            samples.append(elapsed)
            assert framed["frames_fresh"] == frames, (framed["frames_fresh"], frames)
        finally:
            _cleanup_engine(engine, tmp_dir)

    rss_kb = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    best_elapsed = min(samples)
    fps = frames / max(1e-9, best_elapsed)
    return StrategyMetrics(
        strategy=strategy,
        frames=frames,
        elapsed_sec=best_elapsed,
        throughput_fps=fps,
        peak_rss_kb=rss_kb,
        tracemalloc_peak_kb=0.0,
        repeats=repeats,
        elapsed_samples_sec=samples,
        elapsed_stat="min_of_n",
    )


def _run_memory_child(strategy: str, params: dict[str, Any]) -> StrategyMetrics:
    """Single clean pass dedicated to peak-memory measurement.

    The child performs common ingress preparation first (untracked), then starts
    tracemalloc around exactly one framing phase and reads the process RSS
    high-water, so the dense-vs-compact memory differential is not blurred by
    repeated timing passes or arena history.
    """
    strat_kwargs = _strategy_kwargs(strategy)
    frames = params["pans"]
    tmp_dir = tempfile.mkdtemp(prefix="sugar_bench_mem_")
    engine, framer, specs = _prepare_engine(params, tmp_dir)
    try:
        tracemalloc.start()
        t0 = time.perf_counter()
        framer.frame_planned_specs(specs, **strat_kwargs)
        elapsed = time.perf_counter() - t0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
    finally:
        _cleanup_engine(engine, tmp_dir)
    rss_kb = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    return StrategyMetrics(
        strategy=strategy,
        frames=frames,
        elapsed_sec=elapsed,
        throughput_fps=frames / max(1e-9, elapsed),
        peak_rss_kb=rss_kb,
        tracemalloc_peak_kb=peak_bytes / 1024.0,
        repeats=1,
        elapsed_samples_sec=[elapsed],
        elapsed_stat="single_memory_pass",
    )


def _fork_measure(
    strategy: str,
    params: dict[str, Any],
    repeats: int,
    kind: str = "timing",
) -> StrategyMetrics:
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        try:
            if kind == "memory":
                metrics = _run_memory_child(strategy, params)
            else:
                metrics = _run_timing_child(strategy, params, repeats)
            os.write(write_fd, pickle.dumps(metrics))
        except Exception as exc:  # pragma: no cover - propagated to parent
            os.write(write_fd, pickle.dumps({"error": f"{type(exc).__name__}: {exc}"}))
        finally:
            os.close(write_fd)
            os._exit(0)
    os.close(write_fd)
    chunks = b""
    while True:
        part = os.read(read_fd, 1 << 20)
        if not part:
            break
        chunks += part
    os.close(read_fd)
    waited_pid, wait_status, _rusage = os.wait4(pid, 0)
    if os.WIFEXITED(wait_status) and os.WEXITSTATUS(wait_status) != 0:
        raise RuntimeError(f"Benchmark worker {strategy}/{kind} exited nonzero: {wait_status}")
    payload = pickle.loads(chunks)
    if isinstance(payload, dict) and "error" in payload:
        raise RuntimeError(f"Benchmark worker {strategy}/{kind} failed: {payload['error']}")
    return payload


def run_benchmark(
    *,
    pans: int = 5000,
    events_per_pan: int = 5,
    seed: int = 20261209,
    repeats: int = 6,
    strategies: tuple[str, ...] = ("pan_isolated", "mixed_dense", "mixed_compact"),
) -> BenchmarkReport:
    params: dict[str, Any] = {
        "pans": int(pans),
        "events_per_pan": int(events_per_pan),
        "seed": int(seed),
    }
    # Throughput: repeated timing children (min-of-N).
    timing: dict[str, StrategyMetrics] = {
        strategy: _fork_measure(strategy, params, repeats, kind="timing")
        for strategy in strategies
    }
    # Memory: one clean single-pass child per strategy with phase-local
    # tracemalloc and process RSS high-water.
    memory: dict[str, StrategyMetrics] = {
        strategy: _fork_measure(strategy, params, 1, kind="memory")
        for strategy in strategies
    }

    # Merge: throughput/latency from timing runs, memory from the clean pass.
    metrics: dict[str, StrategyMetrics] = {}
    for strategy in strategies:
        merged = timing[strategy]
        merged.peak_rss_kb = memory[strategy].peak_rss_kb
        merged.tracemalloc_peak_kb = memory[strategy].tracemalloc_peak_kb
        metrics[strategy] = merged

    by_name = {name: m.to_dict() for name, m in metrics.items()}
    iso = timing["pan_isolated"]
    dense_mem = memory["mixed_dense"]
    compact_mem = memory["mixed_compact"]
    compact = metrics["mixed_compact"]
    dense_timing = timing["mixed_dense"]

    speedup = compact.throughput_fps / max(1e-9, iso.throughput_fps)
    rss_ratio = compact_mem.peak_rss_kb / max(1, dense_mem.peak_rss_kb)
    tm_ratio = compact_mem.tracemalloc_peak_kb / max(1.0, dense_mem.tracemalloc_peak_kb)
    dense_speedup = compact.throughput_fps / max(1e-9, dense_timing.throughput_fps)

    throughput_pass = speedup >= THROUGHPUT_SPEEDUP_MIN
    memory_rss_pass = rss_ratio <= PEAK_MEMORY_RATIO_MAX
    # The phase-local tracemalloc peak is the authoritative memory gate (it
    # isolates the dense padded tensor vs compact kernel allocation difference);
    # the clean single-pass RSS ratio is the operational high-water evidence.
    memory_tm_pass = tm_ratio <= PEAK_MEMORY_RATIO_MAX
    memory_pass = memory_tm_pass and memory_rss_pass
    passed = throughput_pass and memory_pass

    gates = {
        "throughput_speedup_compact_vs_pan_isolated": round(speedup, 4),
        "throughput_min_required": THROUGHPUT_SPEEDUP_MIN,
        "throughput_pass": throughput_pass,
        "throughput_compact_fps": round(compact.throughput_fps, 2),
        "throughput_pan_isolated_fps": round(iso.throughput_fps, 2),
        "throughput_stat": compact.elapsed_stat,
        "throughput_speedup_compact_vs_dense": round(dense_speedup, 4),
        "memory_gate_metric": "clean_single_pass_rss_and_tracemalloc",
        "tracemalloc_peak_ratio_compact_vs_dense": round(tm_ratio, 4),
        "memory_max_allowed_ratio": PEAK_MEMORY_RATIO_MAX,
        "memory_pass": memory_pass,
        "memory_tracemalloc_pass": memory_tm_pass,
        "peak_rss_ratio_compact_vs_dense": round(rss_ratio, 4),
        "memory_rss_pass": memory_rss_pass,
        "peak_rss_compact_kb": compact_mem.peak_rss_kb,
        "peak_rss_dense_kb": dense_mem.peak_rss_kb,
        "peak_rss_pan_isolated_kb": memory["pan_isolated"].peak_rss_kb,
        "tracemalloc_peak_compact_kb": round(compact_mem.tracemalloc_peak_kb, 1),
        "tracemalloc_peak_dense_kb": round(dense_mem.tracemalloc_peak_kb, 1),
    }
    workload = {
        "pans": pans,
        "events_per_pan": events_per_pan,
        "canonical_frames": pans,
        "messages_approx": pans * events_per_pan,
        "seed": seed,
        "repeats": repeats,
        "generation_mix": "v1/v2/v3 per message with placeholder injection",
    }
    return BenchmarkReport(
        workload=workload,
        strategies=by_name,
        gates=gates,
        passed=passed,
        thresholds={
            "throughput_speedup_min": THROUGHPUT_SPEEDUP_MIN,
            "peak_memory_ratio_max": PEAK_MEMORY_RATIO_MAX,
        },
    )


def benchmark_to_json(report: BenchmarkReport) -> str:
    return json.dumps(report.to_dict(), indent=2, ensure_ascii=False)
