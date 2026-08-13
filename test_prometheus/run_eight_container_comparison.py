"""Exploratory eight-container cadence comparison.

Run SecBench at a configured 100 ms interval and the Prometheus stack at a
configured 300 ms scrape/housekeeping interval. Raw telemetry and timing data
are kept under ``test_prometheus/eight_container_comparison``.
"""

from __future__ import annotations

import csv
import json
import multiprocessing
from pathlib import Path
import statistics
import sys
import time

import docker


TEST_DIR = Path(__file__).resolve().parent
REPOSITORY_ROOT = TEST_DIR.parent
OBSERVER_DIR = REPOSITORY_ROOT / "observer_effect_validation"
OUTPUT_ROOT = TEST_DIR / "eight_container_comparison"
SECBENCH_OUTPUT = OUTPUT_ROOT / "secbench_100ms"
PROMETHEUS_OUTPUT = OUTPUT_ROOT / "prometheus_300ms"

sys.path.insert(0, str(REPOSITORY_ROOT))
sys.path.insert(0, str(OBSERVER_DIR))
sys.path.insert(0, str(TEST_DIR))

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
from run_container_only_comparison import (  # noqa: E402
    run_secbench_A,
    run_secbench_B,
)
from run_interval_sweep import (  # noqa: E402
    cadence_stats,
    collect_prometheus_results,
    interval_achieved,
    pair_raw_samples,
    scrape_completion_status,
    target_statistics,
    workload_statistics,
)
from run_observer_effect import (  # noqa: E402
    CADVISOR_NAME,
    EXPERIMENT_LABEL,
    NETWORK_NAME,
    NODE_EXPORTER_NAME,
    PROMETHEUS_NAME,
    STACK_NAMES,
    prometheus_query,
    remove_stale_resources,
    run_observer,
    scrape_health,
    start_container,
    write_prometheus_csv,
)


DURATION_SECONDS = 120.0
WARMUP_SECONDS = 15.0
SECBENCH_INTERVAL_SECONDS = 0.1
PROMETHEUS_INTERVAL_MS = 300
WORKER_NAMES = [f"prometheus_01s_worker_{index}" for index in range(1, 9)]


def sample_gap_statistics(csv_path: Path) -> dict:
    with csv_path.open("r", encoding="utf-8", newline="") as source:
        timestamps = [
            int(row["sample_milliseconds"])
            for row in csv.DictReader(source)
            if row.get("sample_milliseconds")
        ]
    gaps = [later - earlier for earlier, later in zip(timestamps, timestamps[1:])]
    if not gaps:
        raise ValueError(f"not enough sample timestamps in {csv_path}")
    ordered = sorted(gaps)
    return {
        "samples": len(timestamps),
        "gap_count": len(gaps),
        "mean_milliseconds": statistics.mean(gaps),
        "median_milliseconds": statistics.median(gaps),
        "p95_milliseconds": ordered[int((len(ordered) - 1) * 0.95)],
        "min_milliseconds": min(gaps),
        "max_milliseconds": max(gaps),
    }


def ensure_workers_running(workers) -> None:
    failures = []
    for worker in workers:
        worker.reload()
        if worker.status != "running":
            logs = worker.logs(tail=20).decode("utf-8", errors="replace")
            failures.append(f"{worker.name}: {worker.status}\n{logs}")
    if failures:
        raise RuntimeError("worker containers are not running:\n" + "\n".join(failures))


def run_secbench() -> dict:
    if SECBENCH_OUTPUT.exists():
        raise FileExistsError(f"refusing to overwrite {SECBENCH_OUTPUT}")
    output_a = SECBENCH_OUTPUT / "target_telemetry"
    output_b = SECBENCH_OUTPUT / "observer_overhead"
    output_a.mkdir(parents=True)
    output_b.mkdir(parents=True)

    client = docker.from_env()
    remove_stale_resources(client)
    created = []
    monitor_a = None
    monitor_b = None
    try:
        worker_volume = {
            str(OBSERVER_DIR / "worker.py"): {"bind": "/worker.py", "mode": "ro"}
        }
        workers = [
            start_container(
                client,
                created,
                image=WORKER_IMAGE,
                command=["python", "/worker.py", str(int(DURATION_SECONDS + 50))],
                volumes=worker_volume,
                name=name,
            )
            for name in WORKER_NAMES
        ]
        ensure_workers_running(workers)

        monitor_a = multiprocessing.Process(
            target=run_secbench_A,
            args=(
                WORKER_NAMES,
                str(output_a),
                SECBENCH_INTERVAL_SECONDS,
                DURATION_SECONDS + 5,
            ),
        )
        monitor_a.start()
        time.sleep(1.5)

        write_run_metadata(
            str(output_a),
            str(REPOSITORY_ROOT),
            {
                "experiment": "eight_container_cadence_comparison",
                "role": "SecBench target telemetry",
                "duration_seconds": DURATION_SECONDS,
                "warmup_seconds": WARMUP_SECONDS,
                "configured_interval_seconds": SECBENCH_INTERVAL_SECONDS,
                "worker_containers": len(WORKER_NAMES),
            },
            workers,
        )
        write_run_metadata(
            str(output_b),
            str(REPOSITORY_ROOT),
            {
                "experiment": "eight_container_cadence_comparison",
                "role": "external SecBench observer",
                "duration_seconds": DURATION_SECONDS,
                "warmup_seconds": WARMUP_SECONDS,
                "configured_interval_seconds": 1.0,
                "worker_containers": len(WORKER_NAMES),
                "ram_accounting": "process_tree_rss",
            },
            workers,
        )

        monitor_b = multiprocessing.Process(
            target=run_secbench_B,
            args=([monitor_a.pid], [], str(output_b), 1.0, DURATION_SECONDS),
        )
        monitor_b.start()
        print("[SecBench/8 containers] observing for 120 seconds")
        monitor_b.join(DURATION_SECONDS + 30)
        monitor_a.join(30)
        if monitor_b.is_alive() or monitor_a.is_alive():
            raise RuntimeError("SecBench comparison exceeded its shutdown allowance")
        if monitor_b.exitcode != 0 or monitor_a.exitcode != 0:
            raise RuntimeError(
                f"SecBench monitors exited A={monitor_a.exitcode}, B={monitor_b.exitcode}"
            )

        target_csv = (
            output_a
            / f"results-{output_a.name}"
            / f"live_metrics-{output_a.name}.csv"
        )
        observer_csv = (
            output_b
            / f"results-{output_b.name}"
            / f"live_metrics-{output_b.name}.csv"
        )
        validate_columns(
            str(target_csv),
            required=(
                "sample_milliseconds",
                "container_metrics_cpu_percent",
                "container_metrics_memory_current",
            ),
        )
        target_means = read_metric_means(str(target_csv), source="container")
        overhead = read_metric_means(str(observer_csv), source="process")
        write_validation(str(output_a), target_means)
        write_validation(str(output_b), overhead)
        result = {
            "system": "SecBench",
            "worker_containers": len(WORKER_NAMES),
            "configured_interval_milliseconds": 100,
            "target_sample_cadence": sample_gap_statistics(target_csv),
            "observer_overhead": overhead,
        }
        (SECBENCH_OUTPUT / "result.json").write_text(
            json.dumps(result, indent=2, sort_keys=True), encoding="utf-8"
        )
        return result
    finally:
        for process in (monitor_b, monitor_a):
            if process is not None and process.is_alive():
                process.terminate()
                process.join()
        for container in reversed(created):
            try:
                container.remove(force=True)
            except docker.errors.NotFound:
                pass


def write_prometheus_config() -> Path:
    config = PROMETHEUS_OUTPUT / "prometheus.yml"
    duration = f"{PROMETHEUS_INTERVAL_MS}ms"
    config.write_text(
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
    return config


def run_prometheus() -> dict:
    if PROMETHEUS_OUTPUT.exists():
        raise FileExistsError(f"refusing to overwrite {PROMETHEUS_OUTPUT}")
    PROMETHEUS_OUTPUT.mkdir(parents=True)
    config_path = write_prometheus_config()

    client = docker.from_env()
    remove_stale_resources(client)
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
                command=["python", "/worker.py", str(int(DURATION_SECONDS + 50))],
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
                f"--housekeeping_interval={PROMETHEUS_INTERVAL_MS}ms",
                f"--max_housekeeping_interval={PROMETHEUS_INTERVAL_MS}ms",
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
            str(PROMETHEUS_OUTPUT),
            str(REPOSITORY_ROOT),
            {
                "experiment": "eight_container_cadence_comparison",
                "duration_seconds": DURATION_SECONDS,
                "warmup_seconds": WARMUP_SECONDS,
                "prometheus_scrape_interval_milliseconds": PROMETHEUS_INTERVAL_MS,
                "prometheus_scrape_timeout_milliseconds": PROMETHEUS_INTERVAL_MS,
                "cadvisor_housekeeping_interval_milliseconds": PROMETHEUS_INTERVAL_MS,
                "cadvisor_dynamic_housekeeping": False,
                "observer_interval_seconds": 1.0,
                "worker_containers": len(WORKER_NAMES),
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
        ensure_workers_running(workers)

        observer = multiprocessing.Process(
            target=run_observer,
            args=(str(PROMETHEUS_OUTPUT), DURATION_SECONDS),
        )
        monitoring_start = time.time()
        observer.start()
        print("[Prometheus/8 containers] observing for 120 seconds")
        observer.join(DURATION_SECONDS + 30)
        if observer.is_alive():
            raise RuntimeError("Prometheus observer exceeded its shutdown allowance")
        if observer.exitcode != 0:
            raise RuntimeError(f"Prometheus observer exited {observer.exitcode}")
        monitoring_end = time.time()

        raw_results = collect_prometheus_results(
            prometheus,
            monitoring_start,
            monitoring_end,
            query_step_ms=50,
            worker_names=WORKER_NAMES,
        )
        (PROMETHEUS_OUTPUT / "prometheus_query_results.json").write_text(
            json.dumps(raw_results, indent=2, sort_keys=True), encoding="utf-8"
        )
        write_prometheus_csv(PROMETHEUS_OUTPUT, raw_results)
        (PROMETHEUS_OUTPUT / "prometheus_scrape_health.json").write_text(
            json.dumps(scrape_health(prometheus), indent=2, sort_keys=True),
            encoding="utf-8",
        )

        targets = target_statistics(raw_results, monitoring_start, monitoring_end)
        workload = workload_statistics(raw_results, monitoring_start, monitoring_end)
        exact, exact_reasons = interval_achieved(
            PROMETHEUS_INTERVAL_MS,
            DURATION_SECONDS,
            targets,
            workload,
            worker_names=WORKER_NAMES,
        )
        complete, completion_reasons = scrape_completion_status(
            targets, workload, worker_names=WORKER_NAMES
        )
        node_samples = pair_raw_samples(
            raw_results["node_cpu"],
            raw_results["node_cpu_timestamp"],
            monitoring_start,
            monitoring_end,
        )
        host = cadence_stats(node_samples[0]["samples"]) if node_samples else cadence_stats([])

        observer_csv = (
            PROMETHEUS_OUTPUT
            / f"results-{PROMETHEUS_OUTPUT.name}"
            / f"live_metrics-{PROMETHEUS_OUTPUT.name}.csv"
        )
        validate_columns(
            str(observer_csv),
            required=(
                "container_metrics_cpu_percent",
                "container_metrics_memory_current",
            ),
        )
        overhead = read_metric_means(str(observer_csv), source="container")
        write_validation(str(PROMETHEUS_OUTPUT), overhead)
        result = {
            "system": "Prometheus stack",
            "worker_containers": len(WORKER_NAMES),
            "configured_interval_milliseconds": PROMETHEUS_INTERVAL_MS,
            "all_scrapes_complete": complete,
            "scrape_completion_failure_reasons": completion_reasons,
            "exact_configured_cadence_achieved": exact,
            "exact_cadence_failure_reasons": exact_reasons,
            "targets": targets,
            "workload_series": workload,
            "host_series": {"node_cpu": host},
            "observer_overhead": overhead,
        }
        (PROMETHEUS_OUTPUT / "result.json").write_text(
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


def write_summary(secbench: dict, prometheus: dict) -> None:
    cadvisor = prometheus["targets"]["cadvisor"]
    worker_gaps = [
        series["source_gap_seconds"]
        for series in prometheus["workload_series"]["worker_cpu"].values()
    ]
    median_gap = statistics.mean(item["median"] for item in worker_gaps)
    max_gap = max(item["max"] for item in worker_gaps)
    lines = [
        "# Exploratory eight-container cadence comparison",
        "",
        "This is one 120-second exploratory run per configuration, not a replicated manuscript result.",
        "",
        "| System | Configured interval | Completed/fresh cadence result | Observer CPU | Observer RAM |",
        "|---|---:|---|---:|---:|",
        (
            f"| SecBench | 100 ms | mean {secbench['target_sample_cadence']['mean_milliseconds']:.1f} ms; "
            f"median {secbench['target_sample_cadence']['median_milliseconds']:.1f} ms; "
            f"p95 {secbench['target_sample_cadence']['p95_milliseconds']:.1f} ms | "
            f"{secbench['observer_overhead']['avg_cpu']:.2f}% | "
            f"{secbench['observer_overhead']['avg_ram_mb']:.2f} MB (process-tree RSS) |"
        ),
        (
            f"| Prometheus + cAdvisor + node-exporter | 300 ms | "
            f"cAdvisor success {cadvisor['success_ratio'] * 100:.2f}%; "
            f"fresh container median {median_gap * 1000:.1f} ms; "
            f"maximum {max_gap * 1000:.1f} ms | "
            f"{prometheus['observer_overhead']['avg_cpu']:.2f}% | "
            f"{prometheus['observer_overhead']['avg_ram_mb']:.2f} MB (cgroup memory.current) |"
        ),
        "",
        "Prometheus scrape completion and fresh cAdvisor sample cadence are reported separately. "
        "The RAM columns use different accounting domains and must not be interpreted as directly equivalent.",
    ]
    (OUTPUT_ROOT / "RESULTS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (OUTPUT_ROOT / "summary.json").write_text(
        json.dumps(
            {"secbench": secbench, "prometheus": prometheus},
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )


def main() -> None:
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    secbench = run_secbench()
    prometheus = run_prometheus()
    write_summary(secbench, prometheus)
    print(f"Results written to {OUTPUT_ROOT}")


if __name__ == "__main__":
    main()
