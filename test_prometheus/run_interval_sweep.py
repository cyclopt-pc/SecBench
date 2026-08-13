"""Find the minimum common stable interval for the Prometheus test stack."""

from __future__ import annotations

import argparse
import json
import multiprocessing
from pathlib import Path
import re
import statistics
import sys
import time

import docker


TEST_DIR = Path(__file__).resolve().parent
REPOSITORY_ROOT = TEST_DIR.parent
OBSERVER_DIR = REPOSITORY_ROOT / "observer_effect_validation"
sys.path.insert(0, str(TEST_DIR))
sys.path.insert(0, str(OBSERVER_DIR))

from experiment_utils import (  # noqa: E402
    CADVISOR_IMAGE,
    NODE_EXPORTER_IMAGE,
    PROMETHEUS_IMAGE,
    WORKER_IMAGE,
    read_metric_means,
    validate_columns,
    write_run_metadata,
    write_validation,
)
from run_observer_effect import (  # noqa: E402
    CADVISOR_NAME,
    EXPERIMENT_LABEL,
    NETWORK_NAME,
    NODE_EXPORTER_NAME,
    PROMETHEUS_NAME,
    STACK_NAMES,
    WORKER_NAMES,
    assert_workers_running,
    matrix_series,
    prometheus_query,
    prometheus_range_query,
    remove_stale_resources,
    run_observer,
    scrape_health,
    start_container,
    write_prometheus_csv,
)


SWEEP_DIR = TEST_DIR / "interval_sweep"
DEFAULT_INTERVALS_MS = (100, 300, 500, 600, 700, 800, 900, 1000)


def percentile(values, percentage):
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * percentage
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def numeric_stats(values):
    if not values:
        return {
            "count": 0,
            "min": None,
            "median": None,
            "p95": None,
            "p99": None,
            "max": None,
            "mean": None,
        }
    return {
        "count": len(values),
        "min": min(values),
        "median": statistics.median(values),
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
        "max": max(values),
        "mean": statistics.mean(values),
    }


def labels_key(labels):
    return tuple(
        sorted((key, value) for key, value in labels.items() if key != "__name__")
    )


def pair_raw_samples(values_result, timestamp_result, start, end):
    timestamp_series = {
        labels_key(series.get("metric", {})): series
        for series in matrix_series(timestamp_result)
    }
    paired = []
    for value_series in matrix_series(values_result):
        key = labels_key(value_series.get("metric", {}))
        source_series = timestamp_series.get(key)
        if source_series is None:
            continue
        source_by_evaluation = {
            float(evaluation): float(source_timestamp)
            for evaluation, source_timestamp in source_series.get("values", [])
        }
        raw_by_source_timestamp = {}
        for evaluation, value in value_series.get("values", []):
            source_timestamp = source_by_evaluation.get(float(evaluation))
            if source_timestamp is None or not start <= source_timestamp <= end:
                continue
            raw_by_source_timestamp[source_timestamp] = float(value)
        raw_samples = sorted(raw_by_source_timestamp.items())
        paired.append(
            {
                "metric": value_series.get("metric", {}),
                "samples": raw_samples,
            }
        )
    return paired


def cadence_stats(samples):
    timestamps = [timestamp for timestamp, _ in samples]
    gaps = [
        later - earlier
        for earlier, later in zip(timestamps, timestamps[1:])
    ]
    return {
        "fresh_samples": len(samples),
        "source_gap_seconds": numeric_stats(gaps),
    }


def collect_prometheus_results(
    prometheus, start, end, query_step_ms, worker_names=WORKER_NAMES
):
    worker_pattern = "|".join(re.escape(name) for name in worker_names)
    worker_matcher = f'name=~"({worker_pattern})"'
    queries = {
        "up": 'up{job=~"cadvisor|node-exporter"}',
        "up_timestamp": 'timestamp(up{job=~"cadvisor|node-exporter"})',
        "scrape_duration": (
            'scrape_duration_seconds{job=~"cadvisor|node-exporter"}'
        ),
        "scrape_duration_timestamp": (
            'timestamp(scrape_duration_seconds{job=~"cadvisor|node-exporter"})'
        ),
        "scrape_samples": (
            'scrape_samples_scraped{job=~"cadvisor|node-exporter"}'
        ),
        "scrape_samples_timestamp": (
            'timestamp(scrape_samples_scraped{job=~"cadvisor|node-exporter"})'
        ),
        "worker_cpu": (
            "container_cpu_usage_seconds_total"
            f'{{job="cadvisor",{worker_matcher},cpu="total"}}'
        ),
        "worker_cpu_timestamp": (
            "timestamp(container_cpu_usage_seconds_total"
            f'{{job="cadvisor",{worker_matcher},cpu="total"}})'
        ),
        "worker_memory": (
            "container_memory_working_set_bytes"
            f'{{job="cadvisor",{worker_matcher}}}'
        ),
        "worker_memory_timestamp": (
            "timestamp(container_memory_working_set_bytes"
            f'{{job="cadvisor",{worker_matcher}}})'
        ),
        "node_cpu": (
            'node_cpu_seconds_total{job="node-exporter",cpu="0",mode="idle"}'
        ),
        "node_cpu_timestamp": (
            "timestamp(node_cpu_seconds_total"
            '{job="node-exporter",cpu="0",mode="idle"})'
        ),
    }
    step = f"{query_step_ms}ms"
    return {
        name: {
            "query": query,
            "response": prometheus_range_query(
                prometheus, query, start, end, step=step
            ),
        }
        for name, query in queries.items()
    }


def target_statistics(results, start, end):
    paired_up = pair_raw_samples(
        results["up"], results["up_timestamp"], start, end
    )
    paired_duration = {
        item["metric"].get("job"): item
        for item in pair_raw_samples(
            results["scrape_duration"],
            results["scrape_duration_timestamp"],
            start,
            end,
        )
    }
    paired_samples = {
        item["metric"].get("job"): item
        for item in pair_raw_samples(
            results["scrape_samples"],
            results["scrape_samples_timestamp"],
            start,
            end,
        )
    }

    targets = {}
    for item in paired_up:
        job = item["metric"].get("job")
        samples = item["samples"]
        statuses = [value for _, value in samples]
        successful = sum(value == 1.0 for value in statuses)
        durations = [
            value for _, value in paired_duration.get(job, {}).get("samples", [])
        ]
        returned_samples = [
            value for _, value in paired_samples.get(job, {}).get("samples", [])
        ]
        targets[job] = {
            "attempted_scrapes": len(statuses),
            "successful_scrapes": successful,
            "failed_scrapes": len(statuses) - successful,
            "success_ratio": successful / len(statuses) if statuses else None,
            **cadence_stats(samples),
            "scrape_duration_seconds": numeric_stats(durations),
            "samples_returned_per_scrape": numeric_stats(returned_samples),
        }
    return targets


def workload_statistics(results, start, end):
    output = {}
    for metric_name, timestamp_name in (
        ("worker_cpu", "worker_cpu_timestamp"),
        ("worker_memory", "worker_memory_timestamp"),
    ):
        series_results = {}
        for item in pair_raw_samples(
            results[metric_name], results[timestamp_name], start, end
        ):
            name = item["metric"].get("name", "unknown")
            values = [value for _, value in item["samples"]]
            series_results[name] = {
                **cadence_stats(item["samples"]),
                "values": numeric_stats(values),
            }
        output[metric_name] = series_results
    return output


def interval_achieved(
    interval_ms, duration, targets, workload, worker_names=WORKER_NAMES
):
    tolerance_seconds = interval_ms / 1000.0 * 1.5
    minimum_attempts = max(1, int(duration * 1000 / interval_ms) - 3)
    reasons = []
    for job in ("cadvisor", "node-exporter"):
        target = targets.get(job)
        if target is None:
            reasons.append(f"{job}: no scrape-control series")
            continue
        if target["failed_scrapes"]:
            reasons.append(f"{job}: {target['failed_scrapes']} failed scrapes")
        if target["attempted_scrapes"] < minimum_attempts:
            reasons.append(
                f"{job}: only {target['attempted_scrapes']} scrape timestamps; "
                f"expected at least {minimum_attempts}"
            )
        max_gap = target["source_gap_seconds"]["max"]
        if max_gap is None or max_gap > tolerance_seconds:
            reasons.append(
                f"{job}: maximum source gap {max_gap} exceeds "
                f"{tolerance_seconds:.6f} s"
            )

    expected_workers = set(worker_names)
    for metric_name in ("worker_cpu", "worker_memory"):
        series = workload.get(metric_name, {})
        missing = sorted(expected_workers - set(series))
        if missing:
            reasons.append(f"{metric_name}: missing {', '.join(missing)}")
        for worker_name in sorted(expected_workers & set(series)):
            max_gap = series[worker_name]["source_gap_seconds"]["max"]
            if max_gap is None or max_gap > tolerance_seconds:
                reasons.append(
                    f"{metric_name}/{worker_name}: maximum source gap "
                    f"{max_gap} exceeds {tolerance_seconds:.6f} s"
                )
    return not reasons, reasons


def scrape_completion_status(targets, workload, worker_names=WORKER_NAMES):
    reasons = []
    for job in ("cadvisor", "node-exporter"):
        target = targets.get(job)
        if target is None:
            reasons.append(f"{job}: no scrape-control series")
            continue
        if target["failed_scrapes"]:
            reasons.append(f"{job}: {target['failed_scrapes']} failed scrapes")
        minimum_returned = target["samples_returned_per_scrape"]["min"]
        if minimum_returned is None or minimum_returned <= 0:
            reasons.append(f"{job}: at least one scrape returned no target metrics")

    expected_workers = set(worker_names)
    for metric_name in ("worker_cpu", "worker_memory"):
        series = workload.get(metric_name, {})
        missing = sorted(expected_workers - set(series))
        if missing:
            reasons.append(f"{metric_name}: missing {', '.join(missing)}")
    return not reasons, reasons


def add_result_interpretation(result):
    complete, completion_reasons = scrape_completion_status(
        result["targets"], result["workload_series"]
    )
    result["all_scrapes_complete"] = complete
    result["scrape_completion_failure_reasons"] = completion_reasons
    result["exact_configured_cadence_achieved"] = result.pop(
        "common_interval_achieved",
        result.get("exact_configured_cadence_achieved", False),
    )
    if "host_series" not in result:
        raw_path = (
            SWEEP_DIR
            / f"interval_{result['interval_milliseconds']}ms"
            / "prometheus_query_results.json"
        )
        if raw_path.exists():
            raw = json.loads(raw_path.read_text(encoding="utf-8"))
            node_series = pair_raw_samples(
                raw["node_cpu"], raw["node_cpu_timestamp"], 0, float("inf")
            )
            result["host_series"] = {
                "node_cpu": cadence_stats(node_series[0]["samples"])
                if node_series
                else cadence_stats([])
            }
    return result


def write_config(output_dir, interval_ms):
    config_path = output_dir / "prometheus.yml"
    duration = f"{interval_ms}ms"
    config_path.write_text(
        "global:\n"
        f"  scrape_interval: {duration}\n"
        f"  scrape_timeout: {duration}\n"
        f"  evaluation_interval: {duration}\n\n"
        "scrape_configs:\n"
        "  - job_name: cadvisor\n"
        "    static_configs:\n"
        f"      - targets: [{CADVISOR_NAME}:8080]\n\n"
        "  - job_name: node-exporter\n"
        "    static_configs:\n"
        f"      - targets: [{NODE_EXPORTER_NAME}:9100]\n",
        encoding="utf-8",
    )
    return config_path


def run_interval(interval_ms, duration, warmup):
    output_dir = SWEEP_DIR / f"interval_{interval_ms}ms"
    result_path = output_dir / "interval_result.json"
    if result_path.exists():
        return json.loads(result_path.read_text(encoding="utf-8"))
    if output_dir.exists():
        raise FileExistsError(f"incomplete interval output already exists: {output_dir}")
    output_dir.mkdir(parents=True)
    config_path = write_config(output_dir, interval_ms)

    client = docker.from_env()
    created = []
    network = None
    observer = None
    try:
        network = client.networks.create(
            NETWORK_NAME,
            driver="bridge",
            labels={"secbench.experiment": EXPERIMENT_LABEL},
        )
        worker_volume = {
            str(OBSERVER_DIR / "worker.py"): {"bind": "/worker.py", "mode": "ro"}
        }
        workers = [
            start_container(
                client,
                created,
                image=WORKER_IMAGE,
                command=["python", "/worker.py", str(int(duration + 50))],
                volumes=worker_volume,
                name=name,
            )
            for name in WORKER_NAMES
        ]
        cadvisor = start_container(
            client,
            created,
            image=CADVISOR_IMAGE,
            command=[
                f"--housekeeping_interval={interval_ms}ms",
                f"--max_housekeeping_interval={interval_ms}ms",
                "--allow_dynamic_housekeeping=false",
            ],
            volumes={
                "/": {"bind": "/rootfs", "mode": "ro"},
                "/var/run": {"bind": "/var/run", "mode": "ro"},
                "/sys": {"bind": "/sys", "mode": "ro"},
                "/var/lib/docker": {"bind": "/var/lib/docker", "mode": "ro"},
                "/dev/disk": {"bind": "/dev/disk", "mode": "ro"},
            },
            network=NETWORK_NAME,
            name=CADVISOR_NAME,
            privileged=True,
            devices=["/dev/kmsg:/dev/kmsg"],
        )
        node_exporter = start_container(
            client,
            created,
            image=NODE_EXPORTER_IMAGE,
            command=[
                "--path.procfs=/host/proc",
                "--path.sysfs=/host/sys",
                "--collector.filesystem.mount-points-exclude=^/(sys|proc|dev|host|etc)($|/)",
            ],
            volumes={
                "/proc": {"bind": "/host/proc", "mode": "ro"},
                "/sys": {"bind": "/host/sys", "mode": "ro"},
                "/": {"bind": "/rootfs", "mode": "ro"},
            },
            network=NETWORK_NAME,
            name=NODE_EXPORTER_NAME,
        )
        prometheus = start_container(
            client,
            created,
            image=PROMETHEUS_IMAGE,
            volumes={
                str(config_path): {
                    "bind": "/etc/prometheus/prometheus.yml",
                    "mode": "ro",
                }
            },
            network=NETWORK_NAME,
            name=PROMETHEUS_NAME,
        )

        write_run_metadata(
            str(output_dir),
            str(REPOSITORY_ROOT),
            {
                "experiment": "common_interval_sweep",
                "duration_seconds": duration,
                "warmup_seconds": warmup,
                "common_interval_milliseconds": interval_ms,
                "prometheus_scrape_timeout_milliseconds": interval_ms,
                "cadvisor_dynamic_housekeeping": False,
                "observer_interval_seconds": 1.0,
                "worker_containers": 4,
                "monitoring_stack": STACK_NAMES,
                "ram_accounting": "cgroup_v2_memory.current",
            },
            [prometheus, cadvisor, node_exporter, *workers],
        )

        deadline = time.monotonic() + 30
        while True:
            try:
                if prometheus_query(prometheus, "up").get("status") == "success":
                    break
            except Exception:
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError("Prometheus did not become ready")
            time.sleep(0.5)
        time.sleep(10)
        assert_workers_running(workers)

        observer = multiprocessing.Process(
            target=run_observer, args=(str(output_dir), duration)
        )
        monitoring_start = time.time()
        observer.start()
        print(f"[{interval_ms} ms] observing for {duration:.0f} seconds")
        observer.join(duration + 30)
        if observer.is_alive():
            raise RuntimeError("SecBench observer exceeded shutdown allowance")
        if observer.exitcode != 0:
            raise RuntimeError(f"SecBench observer exited {observer.exitcode}")
        monitoring_end = time.time()

        query_step_ms = max(10, min(50, interval_ms // 2))
        prometheus_results = collect_prometheus_results(
            prometheus, monitoring_start, monitoring_end, query_step_ms
        )
        with (output_dir / "prometheus_query_results.json").open(
            "w", encoding="utf-8"
        ) as output_file:
            json.dump(prometheus_results, output_file, indent=2, sort_keys=True)
        write_prometheus_csv(output_dir, prometheus_results)
        with (output_dir / "prometheus_scrape_health.json").open(
            "w", encoding="utf-8"
        ) as output_file:
            json.dump(scrape_health(prometheus), output_file, indent=2, sort_keys=True)

        targets = target_statistics(
            prometheus_results, monitoring_start, monitoring_end
        )
        workload = workload_statistics(
            prometheus_results, monitoring_start, monitoring_end
        )
        achieved, failure_reasons = interval_achieved(
            interval_ms, duration, targets, workload
        )

        csv_path = (
            output_dir
            / f"results-{output_dir.name}"
            / f"live_metrics-{output_dir.name}.csv"
        )
        validate_columns(
            str(csv_path),
            required=(
                "container_metrics_cpu_percent",
                "container_metrics_memory_current",
            ),
        )
        minimum_samples = max(1, int(duration - warmup) - 5)
        overhead = read_metric_means(
            str(csv_path), source="container", minimum_samples=minimum_samples
        )
        write_validation(str(output_dir), overhead)

        result = {
            "interval_milliseconds": interval_ms,
            "duration_seconds": duration,
            "query_evaluation_step_milliseconds": query_step_ms,
            "common_interval_achieved": achieved,
            "failure_reasons": failure_reasons,
            "targets": targets,
            "workload_series": workload,
            "observer_overhead": overhead,
        }
        add_result_interpretation(result)
        result_path.write_text(
            json.dumps(result, indent=2, sort_keys=True), encoding="utf-8"
        )
        return result
    finally:
        if observer is not None and observer.is_alive():
            observer.terminate()
            observer.join()
        for container in reversed(created):
            try:
                container.remove(force=True)
            except docker.errors.NotFound:
                pass
        if network is not None:
            try:
                network.remove()
            except docker.errors.NotFound:
                pass


def format_number(value, digits=3):
    return "—" if value is None else f"{value:.{digits}f}"


def write_sweep_summary(records):
    SWEEP_DIR.mkdir(parents=True, exist_ok=True)
    records = [add_result_interpretation(record) for record in records]
    first_complete = next(
        (record for record in records if record["all_scrapes_complete"]), None
    )
    exact = next(
        (
            record
            for record in records
            if record["exact_configured_cadence_achieved"]
        ),
        None,
    )
    summary = {
        "definition": (
            "Scrape completion requires zero target failures, non-empty "
            "responses, and CPU/memory series for all four workers. Exact "
            "cadence additionally requires the expected scrape timestamps "
            "and no workload source gap above 1.5 configured intervals."
        ),
        "minimum_complete_scrape_interval_milliseconds": first_complete[
            "interval_milliseconds"
        ]
        if first_complete
        else None,
        "minimum_exact_cadence_interval_milliseconds": exact[
            "interval_milliseconds"
        ]
        if exact
        else None,
        "intervals": records,
    }
    (SWEEP_DIR / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8"
    )

    lines = [
        "# Prometheus common-interval sweep",
        "",
        "All intervals are applied equally to Prometheus's cAdvisor and "
        "node-exporter scrape jobs and to cAdvisor housekeeping. The scrape "
        "timeout equals the tested interval.",
        "",
        "| Interval | Complete scrapes | Exact cadence | cAdvisor success | "
        "cAdvisor duration p95 | Metrics/scrape median | Container median "
        "gap | Container max gap | Host median gap | Observer CPU | Observer RAM |",
        "|---:|:---:|:---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for record in records:
        cadvisor = record["targets"].get("cadvisor", {})
        node = record["targets"].get("node-exporter", {})
        duration_stats = cadvisor.get("scrape_duration_seconds", {})
        sample_stats = cadvisor.get("samples_returned_per_scrape", {})
        overhead = record["observer_overhead"]
        success = cadvisor.get("success_ratio")
        worker_series = list(record["workload_series"]["worker_cpu"].values())
        worker_medians = [
            item["source_gap_seconds"]["median"]
            for item in worker_series
            if item["source_gap_seconds"]["median"] is not None
        ]
        worker_maxima = [
            item["source_gap_seconds"]["max"]
            for item in worker_series
            if item["source_gap_seconds"]["max"] is not None
        ]
        host_median = record.get("host_series", {}).get("node_cpu", {}).get(
            "source_gap_seconds", {}
        ).get("median")
        lines.append(
            f"| {record['interval_milliseconds']} ms | "
            f"{'yes' if record['all_scrapes_complete'] else 'no'} | "
            f"{'yes' if record['exact_configured_cadence_achieved'] else 'no'} | "
            f"{format_number(success * 100 if success is not None else None, 2)}% | "
            f"{format_number(duration_stats.get('p95'))} s | "
            f"{format_number(sample_stats.get('median'), 0)} | "
            f"{format_number(statistics.mean(worker_medians) if worker_medians else None)} s | "
            f"{format_number(max(worker_maxima) if worker_maxima else None)} s | "
            f"{format_number(host_median)} s | "
            f"{overhead['avg_cpu']:.2f}% | {overhead['avg_ram_mb']:.2f} MB |"
        )
    lines.extend(["", "## Verdict", ""])
    if first_complete:
        lines.append(
            "The first tested interval with complete, non-empty scrapes for "
            f"both targets was **{first_complete['interval_milliseconds']} ms**."
        )
    else:
        lines.append("No tested interval completed every target scrape.")
    if exact:
        lines.append(
            "The first interval also satisfying the strict exact-cadence "
            f"criterion was **{exact['interval_milliseconds']} ms**."
        )
    else:
        lines.append(
            "No tested interval reproduced its configured spacing exactly; "
            "the effective container cadence includes cAdvisor collection time."
        )
    lines.extend(["", "## Incomplete-scrape details", ""])
    for record in records:
        if record["all_scrapes_complete"]:
            continue
        lines.append(f"### {record['interval_milliseconds']} ms")
        lines.append("")
        lines.extend(
            f"- {reason}"
            for reason in record["scrape_completion_failure_reasons"]
        )
        lines.append("")
    (SWEEP_DIR / "RESULTS.md").write_text("\n".join(lines), encoding="utf-8")


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--warmup", type=float, default=15.0)
    parser.add_argument(
        "--intervals",
        default=",".join(str(value) for value in DEFAULT_INTERVALS_MS),
        help="comma-separated candidate intervals in milliseconds",
    )
    parser.add_argument(
        "--stop-at-first",
        action="store_true",
        help="stop after the first interval satisfying every criterion",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    intervals = [int(value.strip()) for value in args.intervals.split(",")]
    if not intervals or any(value <= 0 for value in intervals):
        raise ValueError("all intervals must be positive")
    if intervals != sorted(set(intervals)):
        raise ValueError("intervals must be unique and increasing")
    if args.duration <= args.warmup:
        raise ValueError("duration must exceed warm-up")

    SWEEP_DIR.mkdir(parents=True, exist_ok=True)
    remove_stale_resources(docker.from_env())
    records = []
    for interval_ms in intervals:
        result = run_interval(interval_ms, args.duration, args.warmup)
        add_result_interpretation(result)
        result_path = SWEEP_DIR / f"interval_{interval_ms}ms" / "interval_result.json"
        result_path.write_text(
            json.dumps(result, indent=2, sort_keys=True), encoding="utf-8"
        )
        records.append(result)
        write_sweep_summary(records)
        cadvisor = result["targets"].get("cadvisor", {})
        print(
            f"[{interval_ms} ms] cAdvisor success="
            f"{cadvisor.get('success_ratio', 0):.2%}; "
            f"complete={result['all_scrapes_complete']}; "
            f"exact={result['exact_configured_cadence_achieved']}"
        )
        if args.stop_at_first and result["all_scrapes_complete"]:
            break


if __name__ == "__main__":
    main()
