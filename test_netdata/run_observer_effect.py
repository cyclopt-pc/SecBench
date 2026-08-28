"""One-second Netdata observer-effect experiment for SecBench evaluation."""

from __future__ import annotations

import argparse
import csv
import json
import multiprocessing
from pathlib import Path
import sys
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import docker


TEST_DIR = Path(__file__).resolve().parent
ROOT = TEST_DIR.parent
OBSERVER_DIR = ROOT / "observer_effect_validation"
sys.path[:0] = [str(ROOT), str(OBSERVER_DIR)]

from experiment_utils import (  # noqa: E402
    WORKER_IMAGE,
    read_metric_means,
    validate_columns,
    write_run_metadata,
    write_validation,
)
from secbench import SecBench  # noqa: E402


NETDATA_IMAGE = (
    "netdata/netdata@sha256:"
    "c45c71eb23ff3f1012bcda7832bf08c0b09954363557e84511bcfaf6cafa3aa8"
)
EXPERIMENT_LABEL = "secbench.netdata_1s_observer"
NETDATA_NAME = "secbench_netdata_1s_agent"
WORKER_NAMES = [f"secbench_netdata_1s_worker_{number}" for number in range(1, 5)]
HOST_CHART_PREFIXES = ("system.", "mem.", "disk.", "net.")


def api(path: str) -> dict:
    with urlopen(f"http://127.0.0.1:19999{path}", timeout=20) as response:
        return json.load(response)


def chart_history(chart: str, seconds: float) -> dict:
    """Return Netdata's native Tier-0 samples for one chart."""
    query = urlencode({"chart": chart, "after": -int(seconds), "format": "json"})
    return api(f"/api/v1/data?{query}")


def export_history(output_dir: Path, duration: float) -> None:
    """Persist requested host and target-container charts before cleanup."""
    inventory = api("/api/v1/charts")
    all_charts = sorted(inventory.get("charts", {}))
    worker_prefixes = tuple(f"cgroup_{name}." for name in WORKER_NAMES)
    target_charts = [
        chart for chart in all_charts
        if chart.startswith(HOST_CHART_PREFIXES + worker_prefixes)
    ]
    with (output_dir / "netdata_target_history.jsonl").open("w", encoding="utf-8") as output:
        for chart in target_charts:
            try:
                record = {"chart": chart, "history": chart_history(chart, duration + 20)}
            except Exception as error:  # Preserve an export failure without discarding other charts.
                record = {"chart": chart, "error": str(error)}
            output.write(json.dumps(record, sort_keys=True) + "\n")
    (output_dir / "netdata_target_manifest.json").write_text(json.dumps({
        "host_chart_prefixes": HOST_CHART_PREFIXES,
        "container_targets": WORKER_NAMES,
        "container_chart_prefixes": worker_prefixes,
        "target_charts": target_charts,
    }, indent=2, sort_keys=True))

    # Keep a compact JSON/CSV extract of the comparison charts for convenient analysis.
    charts = ["system.cpu", "system.ram"]
    for name in WORKER_NAMES:
        prefix = f"cgroup_{name}"
        charts.extend([f"{prefix}.cpu", f"{prefix}.mem", f"{prefix}.mem_usage"])

    history = {chart: chart_history(chart, duration + 20) for chart in charts}
    (output_dir / "netdata_history.json").write_text(json.dumps(history, indent=2))
    with (output_dir / "netdata_history.csv").open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=("chart", "timestamp", "dimension", "value"))
        writer.writeheader()
        for chart, result in history.items():
            labels = result.get("labels", [])
            for row in result.get("data", []):
                if not row:
                    continue
                timestamp = row[0]
                for dimension, value in zip(labels[1:], row[1:]):
                    writer.writerow({
                        "chart": chart,
                        "timestamp": timestamp,
                        "dimension": dimension,
                        "value": value,
                    })


def wait_for_netdata(timeout: float = 60.0) -> dict:
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            info = api("/api/v1/info")
            if info:
                return info
        except Exception as error:  # Netdata is still starting.
            last_error = error
        time.sleep(1)
    raise RuntimeError(f"Netdata API did not become ready: {last_error}")


def wait_for_worker_cgroups(timeout: float = 60.0) -> None:
    """Wait for cgroups.plugin to resolve all named workload containers."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        charts = api("/api/v1/charts")
        inventory = json.dumps(charts)
        if all(name in inventory for name in WORKER_NAMES):
            return
        time.sleep(1)
    raise RuntimeError("Netdata did not discover all four workload containers")


def remove_stale_resources(client: docker.DockerClient) -> None:
    for container in client.containers.list(
        all=True, filters={"label": f"secbench.experiment={EXPERIMENT_LABEL}"}
    ):
        container.remove(force=True)


def observe(output_dir: str, duration: float) -> None:
    observer = SecBench(interval=1.0, cwd=output_dir, save_to_file=True)
    analysis_id = Path(output_dir).name
    observer.benchmark_targets(
        containers=[NETDATA_NAME], duration=duration, analysis_id=analysis_id
    )


def start_container(client: docker.DockerClient, created: list, **kwargs):
    labels = dict(kwargs.pop("labels", {}))
    labels["secbench.experiment"] = EXPERIMENT_LABEL
    container = client.containers.run(detach=True, labels=labels, **kwargs)
    created.append(container)
    return container


def run(output_dir: Path, duration: float, warmup: float) -> dict:
    if output_dir.exists():
        raise FileExistsError(f"refusing to overwrite existing result: {output_dir}")
    output_dir.mkdir(parents=True)
    client = docker.from_env()
    created = []
    observer_process = None
    try:
        netdata = start_container(
            client,
            created,
            image=NETDATA_IMAGE,
            name=NETDATA_NAME,
            pid_mode="host",
            network_mode="host",
            cap_add=["SYS_PTRACE", "SYS_ADMIN"],
            security_opt=["apparmor=unconfined"],
            environment={"DISABLE_TELEMETRY": "1"},
            volumes={
                str(TEST_DIR / "netdata.conf"): {
                    "bind": "/etc/netdata/netdata.conf", "mode": "ro"
                },
                "/": {"bind": "/host/root", "mode": "ro"},
                "/etc/passwd": {"bind": "/host/etc/passwd", "mode": "ro"},
                "/etc/group": {"bind": "/host/etc/group", "mode": "ro"},
                "/etc/localtime": {"bind": "/etc/localtime", "mode": "ro"},
                "/proc": {"bind": "/host/proc", "mode": "ro"},
                "/sys": {"bind": "/host/sys", "mode": "ro"},
                "/etc/os-release": {"bind": "/host/etc/os-release", "mode": "ro"},
                "/var/run/docker.sock": {
                    "bind": "/var/run/docker.sock", "mode": "ro"
                },
            },
            tmpfs={"/var/lib/netdata": "rw,size=256m", "/var/cache/netdata": "rw,size=256m"},
        )
        info = wait_for_netdata()

        worker_volume = {
            str(OBSERVER_DIR / "worker.py"): {"bind": "/worker.py", "mode": "ro"}
        }
        workers = [
            start_container(
                client,
                created,
                image=WORKER_IMAGE,
                name=name,
                command=["python", "/worker.py", str(int(duration + 40))],
                volumes=worker_volume,
            )
            for name in WORKER_NAMES
        ]
        wait_for_worker_cgroups()

        write_run_metadata(
            str(output_dir),
            str(ROOT),
            {
                "role": "B",
                "duration_seconds": duration,
                "warmup_seconds": warmup,
                "observer_sampling_interval_seconds": 1.0,
                "netdata_update_every_seconds": 1,
                "netdata_enabled_collectors": ["proc", "cgroups"],
                "netdata_disabled_collectors": [
                    "apps", "tc", "go.d", "python.d", "charts.d", "ebpf"
                ],
                "netdata_export_scope": "host system/memory/disk/network and named worker cgroups",
                "netdata_api": "http://127.0.0.1:19999/api/v1",
                "ram_accounting": "cgroup_v2_memory.current",
                "monitoring_stack": [NETDATA_NAME],
                "workload": "four_container_workers",
                "worker_containers": len(WORKER_NAMES),
            },
            [netdata, *workers],
        )
        observer_process = multiprocessing.Process(
            target=observe, args=(str(output_dir), duration)
        )
        observer_process.start()
        observer_process.join(duration + 40)
        if observer_process.is_alive():
            raise RuntimeError("SecBench observer exceeded its shutdown allowance")
        if observer_process.exitcode != 0:
            raise RuntimeError(f"SecBench observer exited with {observer_process.exitcode}")

        (output_dir / "netdata_info.json").write_text(json.dumps(info, indent=2))
        export_history(output_dir, duration)
        csv_file = output_dir / f"results-{output_dir.name}" / f"live_metrics-{output_dir.name}.csv"
        validate_columns(str(csv_file), required=("container_metrics_cpu_percent", "container_metrics_memory_current"))
        validation = read_metric_means(str(csv_file), source="container")
        write_validation(str(output_dir), validation)
        return validation
    finally:
        if observer_process is not None and observer_process.is_alive():
            observer_process.terminate()
            observer_process.join()
        for container in reversed(created):
            try:
                container.remove(force=True)
            except docker.errors.NotFound:
                pass


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--warmup", type=float, default=15.0)
    parser.add_argument("--name", default="results_netdata_1s_pilot")
    args = parser.parse_args()
    if args.duration <= args.warmup:
        raise ValueError("duration must exceed warmup")
    client = docker.from_env()
    remove_stale_resources(client)
    result = run(TEST_DIR / args.name, args.duration, args.warmup)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
