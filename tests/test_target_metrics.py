"""Focused tests for cgroup naming and the combined-target result schema."""

from collections import deque
import csv
from io import StringIO
from types import SimpleNamespace

import pytest

from secbench.secbench import SecBench
from secbench.utils.docker_manager import CgroupTelemetryError, save_csv
from monitoring_gui.data_manager import categorize_metrics


def _secbench(tmp_path):
    return SecBench(
        interval=0.01,
        cwd=str(tmp_path),
        ishost=False,
        save_to_file=False,
    )


def _plain_shared_metrics(benchmark):
    metrics = benchmark._init_metrics()
    metrics.update({
        "target_process_pid": -1,
        "execution_start": -1,
        "execution_end": -1,
        "cpu_count": None,
        "exit_status": None,
        "std_out": None,
        "err_out": None,
        "terminated": False,
        "skip_benchmarking": False,
    })
    return metrics


def test_target_fields_are_conditionally_initialized(tmp_path):
    benchmark = _secbench(tmp_path)

    ordinary = benchmark._init_metrics()
    targets = benchmark._init_metrics(include_container_metrics=True)

    assert "container_metrics" not in ordinary
    assert "aggregated_metrics" not in ordinary
    assert targets["container_metrics"] == deque()
    assert targets["aggregated_metrics"] == deque()


def test_target_aggregate_contains_only_compatible_fields(tmp_path):
    benchmark = _secbench(tmp_path)
    aggregate = benchmark._aggregate_target_sample(
        10.0,
        {"user": 2.0, "system": 1.0, "iowait": 0.5},
        {"pss": 100, "swap": 5, "rss": 150, "vms": 900},
        {"read_bytes": 20, "write_bytes": 30, "read_count": 4, "write_count": 5},
        3,
        {
            "cpu_percent": 15.0,
            "user_seconds": 3.0,
            "system_seconds": 2.0,
            "memory_current": 200,
            "memory_swap": 7,
            "io_read_bytes": 40,
            "io_write_bytes": 50,
            "tasks_current": 6,
        },
    )

    assert aggregate == {
        "cpu_percent": 25.0,
        "user_seconds": 5.0,
        "system_seconds": 3.0,
        "memory_total_estimate": 300,
        "memory_swap": 12,
        "io_read_bytes": 60,
        "io_write_bytes": 80,
        "tasks_current": 9,
    }


def test_targets_reject_pid_already_in_selected_container(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    container = SimpleNamespace(id="abcdef123456")
    monkeypatch.setattr(
        "builtins.open",
        lambda *args, **kwargs: StringIO("0::/docker/abcdef123456\n"),
    )

    with pytest.raises(ValueError, match="double-count"):
        benchmark._validate_target_sources_do_not_overlap([123], [container])


def test_container_tick_uses_cgroup_names_and_direct_swap(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    cgroup_path = "/test/cgroup"
    files = {
        f"{cgroup_path}/cpu.stat": "usage_usec 2000000\nuser_usec 1500000\nsystem_usec 500000\n",
        "/proc/stat": "cpu  100 0 100 800\n",
        f"{cgroup_path}/memory.current": "500\n",
        f"{cgroup_path}/memory.stat": (
            "anon 300\nfile 150\nactive_anon 200\ninactive_anon 100\n"
            "active_file 90\ninactive_file 60\npgfault 12\npgmajfault 2\n"
        ),
        f"{cgroup_path}/memory.swap.current": "25\n",
        f"{cgroup_path}/io.stat": "8:0 rbytes=1000 wbytes=2000 rios=3 wios=4\n",
        f"{cgroup_path}/pids.current": "7\n",
    }

    def fake_open(path, *args, **kwargs):
        del args, kwargs
        return StringIO(files[path])

    monkeypatch.setattr("builtins.open", fake_open)
    monkeypatch.setattr(
        "secbench.utils.docker_manager.os.path.exists",
        lambda path: path == cgroup_path or path in files,
    )
    container = SimpleNamespace(
        id="abc",
        attrs={"HostConfig": {"NanoCpus": 0}},
    )

    metrics, _ = benchmark.sample_container_tick(
        container,
        {"cgroup_path": cgroup_path, "cpu_ns": 1_000_000_000, "sys_ns": 0},
    )

    assert metrics["memory_current"] == 500
    assert metrics["memory_anon"] == 300
    assert metrics["memory_file"] == 150
    assert metrics["memory_swap"] == 25
    assert metrics["tasks_current"] == 7
    assert metrics["io_read_bytes"] == 1000
    assert metrics["io_write_operations"] == 4
    assert "memory_vms" not in metrics
    assert "memory_rss" not in metrics
    assert "memory_cache" not in metrics
    assert "num_fds" not in metrics
    assert "voluntary_ctx" not in metrics
    assert all(not key.startswith("container_") for key in metrics)


def test_container_tick_resolves_rootless_cgroup_from_container_pid(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    cgroup_path = "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/docker/abc"
    required = ("cpu.stat", "memory.current", "memory.stat", "io.stat", "pids.current")
    files = {
        "/proc/321/cgroup": "0::/user.slice/user-1000.slice/user@1000.service/docker/abc\n",
        f"{cgroup_path}/cpu.stat": "usage_usec 1\nuser_usec 1\nsystem_usec 0\n",
        "/proc/stat": "cpu  1 0 1 8\n",
        f"{cgroup_path}/memory.current": "10\n",
        f"{cgroup_path}/memory.stat": "anon 8\nfile 2\n",
        f"{cgroup_path}/memory.swap.current": "0\n",
        f"{cgroup_path}/io.stat": "8:0 rbytes=0 wbytes=0 rios=0 wios=0\n",
        f"{cgroup_path}/pids.current": "1\n",
    }

    monkeypatch.setattr("builtins.open", lambda path, *args, **kwargs: StringIO(files[path]))
    monkeypatch.setattr(
        "secbench.utils.docker_manager.os.path.exists",
        lambda path: path == cgroup_path or path in {f"{cgroup_path}/{name}" for name in required},
    )
    container = SimpleNamespace(id="abc", attrs={"State": {"Pid": 321}, "HostConfig": {}})

    metrics, state = benchmark.sample_container_tick(container)

    assert state["cgroup_path"] == cgroup_path
    assert state["collector_health"]["status"] == "healthy"
    assert state["collector_health"]["container_pid"] == 321
    assert metrics["memory_current"] == 10


def test_container_tick_rejects_missing_cgroup_instead_of_returning_zeroes(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    monkeypatch.setattr("secbench.utils.docker_manager.os.path.exists", lambda path: False)
    container = SimpleNamespace(id="missing", attrs={"State": {"Pid": 0}, "HostConfig": {}})

    with pytest.raises(CgroupTelemetryError, match="Cannot collect cgroup-v2 telemetry"):
        benchmark.sample_container_tick(container)


def test_secure_collector_uses_same_memory_definitions(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    benchmark.streaming_mode = True
    streamed_chunks = []
    monkeypatch.setattr(benchmark, "_connect_to_AMQP", lambda: (object(), object()))

    def capture_stream(connection, channel, metrics, amqp_buffer):
        del amqp_buffer
        streamed_chunks.append(metrics)
        return connection, channel

    monkeypatch.setattr(benchmark, "_send_metrics_to_AMQP", capture_stream)
    container_id = "abc"
    cgroup_path = f"/sys/fs/cgroup/system.slice/docker-{container_id}.scope"
    files = {
        f"{cgroup_path}/cpu.stat": (
            "usage_usec 1000\n"
            "user_usec 600\n"
            "system_usec 400\n"
        ),
        "/proc/stat": "cpu  100 0 100 800\n",
        f"{cgroup_path}/memory.current": "500\n",
        f"{cgroup_path}/memory.peak": "600\n",
        f"{cgroup_path}/memory.max": "1000\n",
        f"{cgroup_path}/memory.stat": "anon 300\nfile 150\n",
        f"{cgroup_path}/memory.swap.current": "25\n",
        f"{cgroup_path}/io.stat": "8:0 rbytes=10 wbytes=20 rios=1 wios=2\n",
        f"{cgroup_path}/pids.current": "4\n",
        "/proc/123/cgroup": f"0::{cgroup_path[len('/sys/fs/cgroup') :]}\n",
        "/proc/123/net/dev": "",
    }

    def fake_open(path, *args, **kwargs):
        del args, kwargs
        return StringIO(files[path])

    monkeypatch.setattr("builtins.open", fake_open)
    monkeypatch.setattr(
        "secbench.utils.docker_manager.os.path.exists",
        lambda path: path == cgroup_path or path in files,
    )
    monkeypatch.setattr("secbench.utils.docker_manager.time.sleep", lambda seconds: None)

    class FakeContainer:
        id = container_id
        name = "test"
        attrs = {"State": {"Pid": 123}, "HostConfig": {"NanoCpus": 0}}
        status = "running"
        reload_count = 0

        def reload(self):
            self.reload_count += 1
            if self.reload_count >= 3:
                self.status = "exited"

    metrics = benchmark.collect_container_metrics(
        FakeContainer(),
        interval=0,
        save_to_file=False,
    )
    cpu = metrics["container_cpu_stats"]
    memory = metrics["container_memory_stats"]

    assert cpu["cpu_usage"] == [1_000_000]
    assert cpu["user_seconds"] == [0.0006]
    assert cpu["system_seconds"] == [0.0004]
    assert memory["current"] == [500]
    assert memory["peak"] == [600]
    assert memory["limit"] == [1000]
    assert memory["anon"] == [300]
    assert memory["file"] == [150]
    assert memory["swap"] == [25]
    assert "total" not in memory
    assert "usage" not in memory
    assert "rss" not in memory
    assert "cache" not in memory
    assert len(streamed_chunks) == 1
    assert streamed_chunks[0]["container_cpu_stats"]["user_seconds"] == [0.0006]
    assert streamed_chunks[0]["container_cpu_stats"]["system_seconds"] == [0.0004]
    assert metrics["metadata"]["collector_health"]["status"] == "healthy"


def test_secure_csv_exports_cpu_user_and_system_seconds(tmp_path):
    csv_path = tmp_path / "container_metrics.csv"
    metrics = {
        "timestamps_s": [0.1],
        "sample_milliseconds": [100],
        "container_cpu_stats": {
            "cpu_usage": [1_000_000],
            "user_seconds": [0.0006],
            "system_seconds": [0.0004],
            "system_cpu_usage": [2_000_000],
            "online_cpus": [2],
            "cpu_percent": [10.0],
        },
        "container_memory_stats": {},
        "container_io_stats": {
            "read_bytes": {}, "write_bytes": {},
            "read_ops": {}, "write_ops": {},
        },
        "container_network_stats": {},
        "container_pids_stats": {"current": [1]},
    }

    save_csv(metrics, str(csv_path))

    with csv_path.open(newline="", encoding="utf-8") as csv_file:
        row = next(csv.DictReader(csv_file))
    assert float(row["container_cpu_user_seconds"]) == 0.0006
    assert float(row["container_cpu_system_seconds"]) == 0.0004


def test_secure_csv_tolerates_block_device_series_that_appear_late(tmp_path):
    csv_path = tmp_path / "container_metrics.csv"
    metrics = {
        "timestamps_s": [0.1, 0.2],
        "sample_milliseconds": [100, 200],
        "container_cpu_stats": {},
        "container_memory_stats": {},
        "container_io_stats": {
            "read_bytes": {"8:0": [4096]},
            "write_bytes": {"8:0": [0, 1024]},
            "read_ops": {"8:0": [1]},
            "write_ops": {},
        },
        "container_network_stats": {},
        "container_pids_stats": {"current": [1, 1]},
    }

    save_csv(metrics, str(csv_path))

    with csv_path.open(newline="", encoding="utf-8") as csv_file:
        rows = list(csv.DictReader(csv_file))
    assert len(rows) == 2
    assert rows[0]["container_blk_read_bytes"] == "4096"
    assert rows[1]["container_blk_read_bytes"] == "0"
    assert rows[1]["container_blk_write_bytes"] == "1024"


def test_target_dicts_round_trip_through_live_csv(tmp_path):
    benchmark = _secbench(tmp_path)
    benchmark._configure_analysis("target_round_trip")
    metrics = benchmark._init_metrics(include_container_metrics=True)
    metrics["sample_milliseconds"].append(1234)
    metrics["container_metrics"].append({
        "cpu_percent": 10.5,
        "memory_current": 500,
        "memory_anon": 300,
    })
    metrics["aggregated_metrics"].append({
        "cpu_percent": 15.5,
        "memory_total_estimate": 700,
    })

    benchmark._export_live_csv(metrics)
    benchmark.shared_process_dict = _plain_shared_metrics(benchmark)
    benchmark.load_metrics_from_csv()
    raw = benchmark.get_raw_results()

    assert raw["container_metrics"] == [{
        "cpu_percent": 10.5,
        "memory_current": 500,
        "memory_anon": 300,
    }]
    assert raw["aggregated_metrics"] == [{
        "cpu_percent": 15.5,
        "memory_total_estimate": 700,
    }]


def test_raw_results_omit_target_fields_when_not_collected(tmp_path):
    benchmark = _secbench(tmp_path)
    benchmark.shared_process_dict = _plain_shared_metrics(benchmark)

    raw = benchmark.get_raw_results()

    assert "container_metrics" not in raw
    assert "aggregated_metrics" not in raw


def test_target_statistics_are_added_only_when_samples_exist(tmp_path):
    benchmark = _secbench(tmp_path)
    benchmark.shared_process_dict = {
        "container_metrics": [{"cpu_percent": 10.0, "memory_current": 2 * 1024 * 1024}],
        "aggregated_metrics": [{
            "cpu_percent": 15.0,
            "memory_total_estimate": 3 * 1024 * 1024,
        }],
    }
    statistics = {"timeseries": {}, "numericals": {}}

    benchmark._add_target_statistics(statistics)

    assert statistics["timeseries"]["container_metrics"][0]["memory_current"] == 2 * 1024 * 1024
    assert statistics["timeseries"]["aggregated_metrics"][0]["memory_total_estimate"] == 3 * 1024 * 1024
    assert statistics["numericals"]["container_memory_max_current_mb"] == 2.0
    assert statistics["numericals"]["aggregated_memory_max_total_estimate_mb"] == 3.0


def test_gui_discovers_flattened_target_columns():
    categories = categorize_metrics([
        "container_metrics_cpu_percent",
        "container_metrics_memory_current",
        "aggregated_metrics_memory_total_estimate",
    ])

    assert "container_metrics_cpu_percent" in categories["CPU Metrics"]
    assert "container_metrics_memory_current" in categories["System Memory & Swap"]
    assert "aggregated_metrics_memory_total_estimate" in categories["System Memory & Swap"]
