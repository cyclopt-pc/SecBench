"""Run six replicated Prometheus/cAdvisor experiments at a 300 ms interval."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import statistics

import docker

import run_interval_sweep as sweep


TEST_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_DIR = TEST_DIR / "prometheus_300ms_replicates"
INTERVAL_MS = 300


def run_worker_gap_summary(result: dict) -> tuple[float, float]:
    """Return the mean worker median gap and largest worker gap for one run."""
    workers = result["workload_series"]["worker_cpu"].values()
    medians = [
        worker["source_gap_seconds"]["median"]
        for worker in workers
        if worker["source_gap_seconds"]["median"] is not None
    ]
    maxima = [
        worker["source_gap_seconds"]["max"]
        for worker in workers
        if worker["source_gap_seconds"]["max"] is not None
    ]
    if not medians or not maxima:
        raise ValueError("missing fresh cAdvisor worker cadence values")
    return statistics.mean(medians), max(maxima)


def build_summary(
    results: list[dict], duration: float, warmup: float, interval_ms: int
) -> dict:
    cpu = [result["observer_overhead"]["avg_cpu"] for result in results]
    ram = [result["observer_overhead"]["avg_ram_mb"] for result in results]
    success = [result["targets"]["cadvisor"]["success_ratio"] for result in results]
    gaps = [run_worker_gap_summary(result) for result in results]
    median_gaps = [gap[0] for gap in gaps]
    maximum_gaps = [gap[1] for gap in gaps]

    def sample_stddev(values: list[float]) -> float:
        return statistics.stdev(values) if len(values) > 1 else 0.0

    return {
        "configuration": (
            "Prometheus + cAdvisor + node-exporter at "
            f"{interval_ms} ms"
        ),
        "replicates": len(results),
        "duration_seconds_per_replicate": duration,
        "warmup_seconds": warmup,
        "worker_containers": 4,
        "observer_interval_seconds": 1.0,
        "all_runs_scrape_complete": all(
            result["all_scrapes_complete"] for result in results
        ),
        "cpu_percent_mean": statistics.mean(cpu),
        "cpu_percent_sample_stddev": sample_stddev(cpu),
        "ram_mb_mean": statistics.mean(ram),
        "ram_mb_sample_stddev": sample_stddev(ram),
        "cadvisor_success_ratio_mean": statistics.mean(success),
        "cadvisor_success_ratio_min": min(success),
        "fresh_container_median_gap_seconds_mean": statistics.mean(median_gaps),
        "fresh_container_median_gap_seconds_sample_stddev": sample_stddev(
            median_gaps
        ),
        "fresh_container_maximum_gap_seconds": max(maximum_gaps),
        "runs": results,
    }


def write_summary(output_dir: Path, summary: dict, interval_ms: int) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8"
    )
    lines = [
        f"# Replicated Prometheus {interval_ms} ms experiment",
        "",
        f"- Replicates: {summary['replicates']}",
        (
            "- Duration and warm-up: "
            f"{summary['duration_seconds_per_replicate']:.0f} s and "
            f"{summary['warmup_seconds']:.0f} s"
        ),
        f"- Every scrape completed in every run: {summary['all_runs_scrape_complete']}",
        (
            f"- Observer CPU: {summary['cpu_percent_mean']:.2f}% ± "
            f"{summary['cpu_percent_sample_stddev']:.2f}%"
        ),
        (
            f"- Observer RAM: {summary['ram_mb_mean']:.2f} ± "
            f"{summary['ram_mb_sample_stddev']:.2f} MB"
        ),
        (
            "- Mean run-level median fresh-container gap: "
            f"{summary['fresh_container_median_gap_seconds_mean'] * 1000:.1f} ± "
            f"{summary['fresh_container_median_gap_seconds_sample_stddev'] * 1000:.1f} ms"
        ),
        (
            "- Largest fresh-container gap: "
            f"{summary['fresh_container_maximum_gap_seconds'] * 1000:.1f} ms"
        ),
        "",
    ]
    (output_dir / "RESULTS.md").write_text("\n".join(lines), encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=6)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--warmup", type=float, default=15.0)
    parser.add_argument("--interval-ms", type=int, default=INTERVAL_MS)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.runs < 1:
        raise ValueError("runs must be positive")
    if args.interval_ms <= 0:
        raise ValueError("interval-ms must be positive")
    if args.duration <= args.warmup:
        raise ValueError("duration must exceed warm-up")

    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    sweep.remove_stale_resources(docker.from_env())
    results = []
    for run_number in range(1, args.runs + 1):
        run_root = output_dir / f"run_{run_number}"
        sweep.SWEEP_DIR = run_root
        print(f"[replicate {run_number}/{args.runs}] starting")
        result = sweep.run_interval(args.interval_ms, args.duration, args.warmup)
        sweep.add_result_interpretation(result)
        results.append(result)
        summary = build_summary(
            results, args.duration, args.warmup, args.interval_ms
        )
        write_summary(output_dir, summary, args.interval_ms)
        overhead = result["observer_overhead"]
        print(
            f"[replicate {run_number}/{args.runs}] "
            f"CPU={overhead['avg_cpu']:.2f}% "
            f"RAM={overhead['avg_ram_mb']:.2f} MB "
            f"complete={result['all_scrapes_complete']}"
        )

    summary = build_summary(results, args.duration, args.warmup, args.interval_ms)
    if not summary["all_runs_scrape_complete"]:
        raise RuntimeError(
            f"at least one {args.interval_ms} ms replicate had an incomplete scrape"
        )
    print(
        f"CPU={summary['cpu_percent_mean']:.2f}% ± "
        f"{summary['cpu_percent_sample_stddev']:.2f}%; "
        f"RAM={summary['ram_mb_mean']:.2f} ± "
        f"{summary['ram_mb_sample_stddev']:.2f} MB"
    )


if __name__ == "__main__":
    main()
