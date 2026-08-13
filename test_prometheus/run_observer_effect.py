"""Run the Prometheus observer-effect experiment at a 100 ms cadence.

The workload and observer design match the canonical four-container experiment
in observer_effect_validation/run_container_only_comparison.py. Prometheus and
cAdvisor collect at 100 ms, while an external SecBench instance observes the
three-container monitoring stack at 1 second.
"""

from __future__ import annotations

import argparse
import csv
import json
import multiprocessing
import os
from pathlib import Path
import statistics
import sys
import time
from typing import Optional
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import urlopen

import docker


TEST_DIR = Path(__file__).resolve().parent
REPOSITORY_ROOT = TEST_DIR.parent
OBSERVER_DIR = REPOSITORY_ROOT / "observer_effect_validation"
sys.path.insert(0, str(REPOSITORY_ROOT))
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
from secbench import SecBench  # noqa: E402


EXPERIMENT_LABEL = "secbench.prometheus_0.1s_observer"
NETWORK_NAME = "prometheus_01s_observer_network"
PROMETHEUS_NAME = "prometheus_01s_server"
CADVISOR_NAME = "prometheus_01s_cadvisor"
NODE_EXPORTER_NAME = "prometheus_01s_node_exporter"
WORKER_NAMES = [f"prometheus_01s_worker_{index}" for index in range(1, 5)]
STACK_NAMES = [PROMETHEUS_NAME, CADVISOR_NAME, NODE_EXPORTER_NAME]


def run_observer(output_dir: str, duration: float) -> None:
    observer = SecBench(interval=1.0, cwd=output_dir, save_to_file=True)
    analysis_id = Path(output_dir).name
    observer.benchmark_targets(
        pids=[],
        containers=STACK_NAMES,
        duration=duration,
        analysis_id=analysis_id,
    )


def remove_stale_resources(client: docker.DockerClient) -> None:
    """Remove only resources labelled as belonging to this test runner."""
    for container in client.containers.list(
        all=True,
        filters={"label": f"secbench.experiment={EXPERIMENT_LABEL}"},
    ):
        container.remove(force=True)

    for network in client.networks.list(
        names=[NETWORK_NAME],
        filters={"label": f"secbench.experiment={EXPERIMENT_LABEL}"},
    ):
        network.remove()


def prometheus_query(prometheus_container, query: str) -> dict:
    prometheus_container.reload()
    address = prometheus_container.attrs["NetworkSettings"]["Networks"][
        NETWORK_NAME
    ]["IPAddress"]
    url = f"http://{address}:9090/api/v1/query?{urlencode({'query': query})}"
    with urlopen(url, timeout=15) as response:
        return json.load(response)


def prometheus_range_query(
    prometheus_container,
    query: str,
    start: float,
    end: float,
    step: str = "100ms",
) -> dict:
    prometheus_container.reload()
    address = prometheus_container.attrs["NetworkSettings"]["Networks"][
        NETWORK_NAME
    ]["IPAddress"]
    parameters = urlencode(
        {"query": query, "start": start, "end": end, "step": step}
    )
    url = f"http://{address}:9090/api/v1/query_range?{parameters}"
    try:
        with urlopen(url, timeout=60) as response:
            return json.load(response)
    except HTTPError as exc:
        details = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Prometheus range query failed for {query!r}: {exc.code} {details}"
        ) from exc


def scrape_health(prometheus_container) -> dict:
    queries = {
        "current_up": "up",
        "samples_last_30s": "count_over_time(up[30s])",
        "successful_samples_last_30s": "sum_over_time(up[30s])",
        "max_scrape_duration_seconds_last_30s": (
            "max_over_time(scrape_duration_seconds[30s])"
        ),
    }
    return {
        name: prometheus_query(prometheus_container, query)
        for name, query in queries.items()
    }


def collect_prometheus_results(prometheus_container, start: float, end: float) -> dict:
    """Export representative raw series and their real source timestamps."""
    queries = {
        "up": 'up{job=~"cadvisor|node-exporter"}',
        "up_source_timestamp": 'timestamp(up{job=~"cadvisor|node-exporter"})',
        "scrape_duration_seconds": (
            'scrape_duration_seconds{job=~"cadvisor|node-exporter"}'
        ),
        "scrape_samples_scraped": (
            'scrape_samples_scraped{job=~"cadvisor|node-exporter"}'
        ),
        "container_cpu_seconds": (
            'container_cpu_usage_seconds_total{job="cadvisor"}'
        ),
        "container_cpu_source_timestamp": (
            'timestamp(container_cpu_usage_seconds_total{job="cadvisor"})'
        ),
        "container_memory_working_set_bytes": (
            'container_memory_working_set_bytes{job="cadvisor"}'
        ),
        "node_cpu_idle_seconds": (
            'node_cpu_seconds_total{job="node-exporter",cpu="0",mode="idle"}'
        ),
        "node_cpu_source_timestamp": (
            'timestamp(node_cpu_seconds_total{job="node-exporter",cpu="0",mode="idle"})'
        ),
    }
    return {
        name: {
            "query": query,
            "response": prometheus_range_query(
                prometheus_container, query, start, end
            ),
        }
        for name, query in queries.items()
    }


def matrix_series(result: dict) -> list[dict]:
    return result.get("response", {}).get("data", {}).get("result", [])


def series_name(metric: dict) -> str:
    return json.dumps(metric, sort_keys=True, separators=(",", ":"))


def summarize_source_timestamps(result: dict) -> list[dict]:
    summaries = []
    for series in matrix_series(result):
        source_timestamps = sorted(
            {float(value) for _, value in series.get("values", [])}
        )
        gaps = [
            later - earlier
            for earlier, later in zip(source_timestamps, source_timestamps[1:])
        ]
        summaries.append(
            {
                "metric": series.get("metric", {}),
                "evaluation_points": len(series.get("values", [])),
                "unique_source_samples": len(source_timestamps),
                "source_gap_seconds_min": min(gaps) if gaps else None,
                "source_gap_seconds_median": statistics.median(gaps)
                if gaps
                else None,
                "source_gap_seconds_max": max(gaps) if gaps else None,
            }
        )
    return summaries


def summarize_up(result: dict) -> list[dict]:
    summaries = []
    for series in matrix_series(result):
        values = [float(value) for _, value in series.get("values", [])]
        successful = sum(value == 1.0 for value in values)
        summaries.append(
            {
                "metric": series.get("metric", {}),
                "evaluation_points": len(values),
                "successful_points": successful,
                "success_ratio": successful / len(values) if values else None,
            }
        )
    return summaries


def write_prometheus_csv(output_dir: Path, results: dict) -> None:
    path = output_dir / "prometheus_samples.csv"
    with path.open("w", encoding="utf-8", newline="") as output_file:
        writer = csv.DictWriter(
            output_file,
            fieldnames=(
                "query_name",
                "series_labels",
                "evaluation_timestamp_seconds",
                "value",
            ),
        )
        writer.writeheader()
        for query_name, result in results.items():
            for series in matrix_series(result):
                labels = series_name(series.get("metric", {}))
                for timestamp, value in series.get("values", []):
                    writer.writerow(
                        {
                            "query_name": query_name,
                            "series_labels": labels,
                            "evaluation_timestamp_seconds": timestamp,
                            "value": value,
                        }
                    )


def write_interval_validation(output_dir: Path, results: dict) -> dict:
    validation = {
        "configured_interval_seconds": 0.1,
        "explanation": (
            "Source-timestamp queries expose the timestamp of the newest raw "
            "sample selected at each 100 ms evaluation point. Repeated source "
            "timestamps therefore identify stale/reused values."
        ),
        "target_success": summarize_up(results["up"]),
        "up_source_cadence": summarize_source_timestamps(
            results["up_source_timestamp"]
        ),
        "container_cpu_source_cadence": summarize_source_timestamps(
            results["container_cpu_source_timestamp"]
        ),
        "node_cpu_source_cadence": summarize_source_timestamps(
            results["node_cpu_source_timestamp"]
        ),
    }
    with (output_dir / "prometheus_interval_validation.json").open(
        "w", encoding="utf-8"
    ) as validation_file:
        json.dump(validation, validation_file, indent=2, sort_keys=True)
    return validation


def wait_until_ready(prometheus_container, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            response = prometheus_query(prometheus_container, "up")
            if response.get("status") == "success":
                return
        except Exception as exc:  # the HTTP endpoint may still be starting
            last_error = exc
        time.sleep(0.5)
    raise RuntimeError(f"Prometheus did not become ready: {last_error}")


def start_container(client, created, **kwargs):
    labels = dict(kwargs.pop("labels", {}))
    labels["secbench.experiment"] = EXPERIMENT_LABEL
    container = client.containers.run(labels=labels, detach=True, **kwargs)
    created.append(container)
    return container


def assert_workers_running(workers) -> None:
    failures = []
    for worker in workers:
        worker.reload()
        if worker.status != "running":
            logs = worker.logs(tail=20).decode("utf-8", errors="replace")
            failures.append(f"{worker.name}: {worker.status}\n{logs}")
    if failures:
        raise RuntimeError(
            "the four-container workload is not running:\n" + "\n".join(failures)
        )


def run_replicate(run_number: int, duration: float, warmup: float) -> dict:
    output_dir = TEST_DIR / f"results_prometheus_0.1s_run{run_number}"
    if output_dir.exists():
        raise FileExistsError(f"refusing to overwrite existing result: {output_dir}")
    output_dir.mkdir(parents=True)

    client = docker.from_env()
    created_containers = []
    network = None
    observer_process = None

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
                created_containers,
                image=WORKER_IMAGE,
                command=["python", "/worker.py", str(int(duration + 40))],
                volumes=worker_volume,
                name=name,
            )
            for name in WORKER_NAMES
        ]

        cadvisor = start_container(
            client,
            created_containers,
            image=CADVISOR_IMAGE,
            command=[
                "--housekeeping_interval=100ms",
                "--max_housekeeping_interval=100ms",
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
            created_containers,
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
            created_containers,
            image=PROMETHEUS_IMAGE,
            volumes={
                str(TEST_DIR / "prometheus.yml"): {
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
                "replicate": run_number,
                "role": "B",
                "duration_seconds": duration,
                "warmup_seconds": warmup,
                "observer_sampling_interval_seconds": 1.0,
                "prometheus_scrape_interval_seconds": 0.1,
                "prometheus_scrape_timeout_seconds": 0.1,
                "cadvisor_housekeeping_interval_seconds": 0.1,
                "cadvisor_dynamic_housekeeping": False,
                "ram_accounting": "cgroup_v2_memory.current",
                "monitoring_stack": STACK_NAMES,
                "workload": "four_container_workers",
                "worker_containers": len(WORKER_NAMES),
            },
            [prometheus, cadvisor, node_exporter, *workers],
        )

        wait_until_ready(prometheus)
        validation_end = time.time()
        prometheus_range_query(
            prometheus,
            'up{job=~"cadvisor|node-exporter"}',
            validation_end - 1.0,
            validation_end,
        )
        print(f"[run {run_number}] Prometheus ready; allowing 10 s for warm-up scrapes")
        time.sleep(10)
        assert_workers_running(workers)

        observer_process = multiprocessing.Process(
            target=run_observer,
            args=(str(output_dir), duration),
        )
        monitoring_started_at = time.time()
        observer_process.start()
        print(f"[run {run_number}] observing the stack for {duration:.0f} s")
        observer_process.join(duration + 30)
        if observer_process.is_alive():
            raise RuntimeError("SecBench observer exceeded its shutdown allowance")
        if observer_process.exitcode != 0:
            raise RuntimeError(
                f"SecBench observer exited with status {observer_process.exitcode}"
            )
        monitoring_ended_at = time.time()

        health = scrape_health(prometheus)
        with (output_dir / "prometheus_scrape_health.json").open(
            "w", encoding="utf-8"
        ) as health_file:
            json.dump(health, health_file, indent=2, sort_keys=True)

        prometheus_results = collect_prometheus_results(
            prometheus,
            monitoring_started_at,
            monitoring_ended_at,
        )
        with (output_dir / "prometheus_query_results.json").open(
            "w", encoding="utf-8"
        ) as result_file:
            json.dump(prometheus_results, result_file, indent=2, sort_keys=True)
        write_prometheus_csv(output_dir, prometheus_results)
        interval_validation = write_interval_validation(
            output_dir, prometheus_results
        )

        csv_file = (
            output_dir
            / f"results-{output_dir.name}"
            / f"live_metrics-{output_dir.name}.csv"
        )
        validate_columns(
            str(csv_file),
            required=(
                "container_metrics_cpu_percent",
                "container_metrics_memory_current",
            ),
            forbidden=(
                "container_metrics_memory_vms",
                "container_metrics_memory_rss",
                "container_metrics_memory_cache",
            ),
        )
        validation = read_metric_means(str(csv_file), source="container")
        write_validation(str(output_dir), validation)
        print(
            f"[run {run_number}] CPU={validation['avg_cpu']:.2f}% "
            f"RAM={validation['avg_ram_mb']:.2f} MB"
        )
        return {
            **validation,
            "prometheus_interval_validation": interval_validation,
        }
    finally:
        if observer_process is not None and observer_process.is_alive():
            observer_process.terminate()
            observer_process.join()
        for container in reversed(created_containers):
            try:
                container.remove(force=True)
            except docker.errors.NotFound:
                pass
        if network is not None:
            try:
                network.remove()
            except docker.errors.NotFound:
                pass


def write_summary(results: list[dict], duration: float, warmup: float) -> None:
    cpu_values = [result["avg_cpu"] for result in results]
    ram_values = [result["avg_ram_mb"] for result in results]

    def target_ratio(result: dict, job: str) -> Optional[float]:
        target_results = result["prometheus_interval_validation"]["target_success"]
        for target in target_results:
            if target.get("metric", {}).get("job") == job:
                return target.get("success_ratio")
        return None

    cadvisor_ratios = [
        ratio
        for result in results
        if (ratio := target_ratio(result, "cadvisor")) is not None
    ]
    node_exporter_ratios = [
        ratio
        for result in results
        if (ratio := target_ratio(result, "node-exporter")) is not None
    ]
    cadvisor_achieved = len(cadvisor_ratios) == len(results) and all(
        ratio >= 0.99 for ratio in cadvisor_ratios
    )
    summary = {
        "configuration": "Prometheus + cAdvisor + node-exporter at 0.1 s",
        "replicates": len(results),
        "duration_seconds_per_replicate": duration,
        "warmup_seconds": warmup,
        "worker_containers": 4,
        "observer_interval_seconds": 1.0,
        "cpu_percent_mean": statistics.mean(cpu_values),
        "cpu_percent_sample_stddev": statistics.stdev(cpu_values)
        if len(cpu_values) > 1
        else 0.0,
        "ram_mb_mean": statistics.mean(ram_values),
        "ram_mb_sample_stddev": statistics.stdev(ram_values)
        if len(ram_values) > 1
        else 0.0,
        "cadvisor_scrape_success_ratio_mean": statistics.mean(cadvisor_ratios)
        if cadvisor_ratios
        else None,
        "node_exporter_scrape_success_ratio_mean": statistics.mean(
            node_exporter_ratios
        )
        if node_exporter_ratios
        else None,
        "container_telemetry_0.1s_achieved": cadvisor_achieved,
        "runs": results,
    }
    with (TEST_DIR / "summary.json").open("w", encoding="utf-8") as summary_file:
        json.dump(summary, summary_file, indent=2, sort_keys=True)

    print("\nPrometheus 0.1 s observer-effect summary")
    print(
        f"CPU: {summary['cpu_percent_mean']:.2f}% ± "
        f"{summary['cpu_percent_sample_stddev']:.2f}%"
    )
    print(
        f"RAM: {summary['ram_mb_mean']:.2f} ± "
        f"{summary['ram_mb_sample_stddev']:.2f} MB"
    )
    print(
        "cAdvisor scrape success: "
        f"{summary['cadvisor_scrape_success_ratio_mean']:.2%}"
    )
    print(
        "node-exporter scrape success: "
        f"{summary['node_exporter_scrape_success_ratio_mean']:.2%}"
    )
    print(
        "0.1 s container telemetry achieved: "
        f"{summary['container_telemetry_0.1s_achieved']}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=6)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--warmup", type=float, default=15.0)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.runs < 1 or args.duration <= args.warmup:
        raise ValueError("runs must be positive and duration must exceed warm-up")

    client = docker.from_env()
    remove_stale_resources(client)
    expected_outputs = [
        TEST_DIR / f"results_prometheus_0.1s_run{run_number}"
        for run_number in range(1, args.runs + 1)
    ]
    existing = [str(path) for path in expected_outputs if path.exists()]
    if existing:
        raise FileExistsError(
            "refusing to overwrite existing results:\n" + "\n".join(existing)
        )

    results = [
        run_replicate(run_number, args.duration, args.warmup)
        for run_number in range(1, args.runs + 1)
    ]
    write_summary(results, args.duration, args.warmup)


if __name__ == "__main__":
    main()
