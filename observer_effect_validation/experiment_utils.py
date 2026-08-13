"""Shared result validation and reproducibility helpers for observer experiments."""

from datetime import datetime, timezone
import csv
import json
import math
import os
import platform
import subprocess
import sys
from pathlib import Path

import docker
import psutil


DISCARD_SECONDS = 15.0
MIN_STEADY_SAMPLES = 90

# Exact locally verified image digests used by the canonical dataset.
WORKER_IMAGE = "python@sha256:4057d02a202f69bfbfe10f65300519f612eb00fc595b8499f77d3cfe5b1b9fd4"
CADVISOR_IMAGE = "gcr.io/cadvisor/cadvisor@sha256:adc29827d88730174181e9fe221938323baa6ba8c5734c2ec52aa2e86a0c303e"
NODE_EXPORTER_IMAGE = "prom/node-exporter@sha256:1b4e4438faca4dd7e001dd445d161a4a2091b0fededa84093b3a8dfeae1f1be0"
PROMETHEUS_IMAGE = "prom/prometheus@sha256:508729e0e2d18e11fd742a5a5ca70e557b940a93948c3c95fd0123a6fd538b69"


def resolve_live_metrics_path(run_dir):
    """Return a run's live CSV from the current or archived legacy layout."""
    run_path = Path(run_dir)
    current_matches = sorted(
        run_path.glob("results-*/live_metrics-*.csv")
    )
    if len(current_matches) == 1:
        return str(current_matches[0])
    if len(current_matches) > 1:
        raise ValueError(
            f"multiple run-qualified live-metrics files found in {run_path}"
        )

    legacy_path = run_path / "results" / "live_metrics.csv"
    if legacy_path.exists():
        return str(legacy_path)

    raise FileNotFoundError(f"no live-metrics CSV found in {run_path}")


def steady_state_rows(rows, discard_seconds=DISCARD_SECONDS):
    """Filter rows by elapsed sample time instead of assuming one row/second."""
    timestamped = []
    for row in rows:
        try:
            timestamped.append((float(row["sample_milliseconds"]), row))
        except (KeyError, TypeError, ValueError):
            continue

    if not timestamped:
        raise ValueError("result has no valid sample_milliseconds values")

    first_timestamp = timestamped[0][0]
    threshold = first_timestamp + discard_seconds * 1000.0
    return [row for timestamp, row in timestamped if timestamp >= threshold]


def metric_columns(source):
    if source == "container":
        return "container_metrics_cpu_percent", "container_metrics_memory_current"
    if source == "process":
        return "cpu_percentages", "memory_values_rss"
    raise ValueError(f"unknown metric source: {source}")


def validate_columns(csv_file, required=(), forbidden=()):
    with open(csv_file, "r", encoding="utf-8", newline="") as result_file:
        fieldnames = set(csv.DictReader(result_file).fieldnames or [])
    missing = sorted(set(required) - fieldnames)
    unexpected = sorted(set(forbidden) & fieldnames)
    if missing:
        raise ValueError(f"missing required columns: {', '.join(missing)}")
    if unexpected:
        raise ValueError(f"obsolete columns are present: {', '.join(unexpected)}")


def read_metric_means(csv_file, source="process", minimum_samples=MIN_STEADY_SAMPLES):
    """Validate a result CSV and return steady-state CPU/RAM measurements."""
    with open(csv_file, "r", encoding="utf-8", newline="") as result_file:
        reader = csv.DictReader(result_file)
        rows = list(reader)
        fieldnames = set(reader.fieldnames or [])

    cpu_column, memory_column = metric_columns(source)
    required = {"sample_milliseconds", cpu_column, memory_column}
    missing = sorted(required - fieldnames)
    if missing:
        raise ValueError(f"missing required columns: {', '.join(missing)}")

    steady_rows = steady_state_rows(rows)
    values = []
    for row in steady_rows:
        try:
            cpu = float(row[cpu_column])
            memory_bytes = float(row[memory_column])
        except (TypeError, ValueError):
            continue
        if math.isfinite(cpu) and math.isfinite(memory_bytes):
            values.append((cpu, memory_bytes))

    if len(values) < minimum_samples:
        raise ValueError(
            f"only {len(values)} valid steady-state samples; expected at least "
            f"{minimum_samples}"
        )

    cpu_values = [value[0] for value in values]
    memory_mb = [value[1] / (1024 * 1024) for value in values]
    return {
        "raw_samples": len(rows),
        "steady_samples": len(values),
        "avg_cpu": sum(cpu_values) / len(cpu_values),
        "avg_ram_mb": sum(memory_mb) / len(memory_mb),
    }


def _command_output(command, cwd=None):
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            check=False,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip() if result.returncode == 0 else None
    except OSError:
        return None


def _container_image(container):
    try:
        image = container.image
        return {
            "configured_reference": container.attrs.get("Config", {}).get("Image"),
            "image_id": image.id,
            "repo_digests": list(image.attrs.get("RepoDigests") or []),
        }
    except Exception:
        return {"name": getattr(container, "name", "unknown"), "inspect_error": True}


def write_run_metadata(output_dir, repository_root, configuration, containers=()):
    """Write the environment needed to reproduce one experiment result."""
    os.makedirs(output_dir, exist_ok=True)
    client = docker.from_env()
    try:
        docker_version = client.version()
    except Exception as exc:
        docker_version = {"error": str(exc)}

    metadata = {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "configuration": configuration,
        "code": {
            "commit": _command_output(["git", "rev-parse", "HEAD"], repository_root),
            "worktree_status": _command_output(
                ["git", "status", "--short"], repository_root
            ),
        },
        "host": {
            "platform": platform.platform(),
            "kernel": platform.release(),
            "cpu_logical": psutil.cpu_count(logical=True),
            "cpu_physical": psutil.cpu_count(logical=False),
            "memory_bytes": psutil.virtual_memory().total,
            "cgroup_v2": os.path.exists("/sys/fs/cgroup/cgroup.controllers"),
        },
        "software": {
            "python": sys.version,
            "psutil": psutil.__version__,
            "docker_sdk": docker.__version__,
            "docker_engine": docker_version,
            "runsc": _command_output(["runsc", "--version"]),
        },
        "container_images": [_container_image(container) for container in containers],
    }

    metadata_path = os.path.join(output_dir, "experiment_metadata.json")
    with open(metadata_path, "w", encoding="utf-8") as metadata_file:
        json.dump(metadata, metadata_file, indent=2, sort_keys=True)


def write_validation(output_dir, validation):
    path = os.path.join(output_dir, "result_validation.json")
    with open(path, "w", encoding="utf-8") as validation_file:
        json.dump(validation, validation_file, indent=2, sort_keys=True)
