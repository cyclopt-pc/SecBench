"""Tests for the observer-effect experiment safeguards."""

import csv

from observer_effect_validation.experiment_utils import (
    read_metric_means,
    resolve_live_metrics_path,
)
from secbench.secbench import SecBench


def test_child_pid_is_removed_when_selected_parent_is_present(monkeypatch):
    class FakeProcess:
        def __init__(self, pid):
            self.pid = pid

        def parents(self):
            ancestors = {10: [], 11: [10], 20: [], 21: [20]}
            return [FakeProcess(pid) for pid in ancestors[self.pid]]

    monkeypatch.setattr("secbench.secbench.psutil.Process", FakeProcess)

    assert SecBench._independent_root_pids([10, 11, 20, 21, 20]) == [10, 20]


def test_independent_processes_remain_separate_roots(monkeypatch):
    class FakeProcess:
        def __init__(self, pid):
            self.pid = pid

        def parents(self):
            return []

    monkeypatch.setattr("secbench.secbench.psutil.Process", FakeProcess)

    assert SecBench._independent_root_pids([10, 20]) == [10, 20]


def test_observer_warmup_is_filtered_by_timestamp(tmp_path):
    csv_path = tmp_path / "live_metrics.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=[
                "sample_milliseconds",
                "cpu_percentages",
                "memory_values_rss",
            ],
        )
        writer.writeheader()
        writer.writerows([
            {"sample_milliseconds": 1000, "cpu_percentages": 100, "memory_values_rss": 1048576},
            {"sample_milliseconds": 14999, "cpu_percentages": 100, "memory_values_rss": 1048576},
            {"sample_milliseconds": 16000, "cpu_percentages": 20, "memory_values_rss": 2097152},
            {"sample_milliseconds": 17050, "cpu_percentages": 40, "memory_values_rss": 4194304},
        ])

    result = read_metric_means(str(csv_path), minimum_samples=2)

    assert result["steady_samples"] == 2
    assert result["avg_cpu"] == 30
    assert result["avg_ram_mb"] == 3


def test_result_resolver_prefers_run_qualified_layout(tmp_path):
    run_dir = tmp_path / "replicate"
    current_csv = run_dir / "results-exp-1" / "live_metrics-exp-1.csv"
    current_csv.parent.mkdir(parents=True)
    current_csv.touch()

    assert resolve_live_metrics_path(run_dir) == str(current_csv)


def test_result_resolver_keeps_legacy_archives_readable(tmp_path):
    run_dir = tmp_path / "replicate"
    legacy_csv = run_dir / "results" / "live_metrics.csv"
    legacy_csv.parent.mkdir(parents=True)
    legacy_csv.touch()

    assert resolve_live_metrics_path(run_dir) == str(legacy_csv)
