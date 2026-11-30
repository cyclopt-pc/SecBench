"""Focused tests for cgroup naming and the combined-target result schema."""

# Tests intentionally exercise internal metric helpers to verify aggregation,
# availability, and CSV round trips.
# pylint: disable=protected-access

from collections import deque
import csv
from io import StringIO
from types import SimpleNamespace
import json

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


def _container_tick(cpu_percent=5.0, memory_current=100):
    return {
        "cpu_percent": cpu_percent,
        "user_seconds": 1.0,
        "system_seconds": 0.5,
        "memory_current": memory_current,
        "memory_anon": 80,
        "memory_file": 20,
        "memory_swap": 0,
        "memory_active_anon": 0,
        "memory_inactive_anon": 0,
        "memory_active_file": 0,
        "memory_inactive_file": 0,
        "memory_pgfault": 0,
        "memory_pgmajfault": 0,
        "io_read_bytes": 10,
        "io_write_bytes": 20,
        "io_read_operations": 1,
        "io_write_operations": 2,
        "tasks_current": 3,
        "network_rx_bytes": 1000,
        "network_tx_bytes": 2000,
        "network_rx_packets": 10,
        "network_tx_packets": 20,
        "network_rx_dropped": 1,
        "network_tx_dropped": 2,
        "network_rx_errors": 3,
        "network_tx_errors": 4,
    }


def _host_sample():
    return {
        "sys_cpu_times": {"user": 11.0},
        "sys_cpu_percent": 23.5,
        "sys_cpu_times_percent": {"user": 12.0},
        "sys_cpu_stats": {"ctx_switches": 101},
        "sys_cpu_freq": {"current": 2400.0},
        "sys_virtual_memory": {"used": 4096},
        "sys_swap_memory": {"used": 512},
        "sys_disk_io_counters": {"read_bytes": 8192},
        "sys_net_io_counters": {"bytes_sent": 1024},
    }


def _collect_iterations(benchmark, monkeypatch, containers, iterations):
    benchmark.shared_process_dict = _plain_shared_metrics(benchmark)
    checks = 0

    def target_exited():
        nonlocal checks
        checks += 1
        return checks > iterations

    monkeypatch.setattr(benchmark, "_target_process_exited", target_exited)
    monkeypatch.setattr("secbench.secbench.time.sleep", lambda seconds: None)
    benchmark.collect_hardware_usage(target_containers=containers)


def test_target_fields_are_conditionally_initialized(tmp_path):
    benchmark = _secbench(tmp_path)

    ordinary = benchmark._init_metrics()
    targets = benchmark._init_metrics(include_container_metrics=True)

    assert "container_metrics" not in ordinary
    assert "aggregated_metrics" not in ordinary
    assert targets["container_metrics"] == deque()
    assert targets["aggregated_metrics"] == deque()


def test_individual_container_keys_are_safe_and_unique(tmp_path):
    benchmark = _secbench(tmp_path)
    containers = [
        SimpleNamespace(id="aaa111", name="api-worker"),
        SimpleNamespace(id="bbb222", name="api_worker"),
    ]

    descriptors = benchmark._individual_container_descriptors(containers)

    assert descriptors[0]["metric_key"] == "container_api_worker_metrics"
    assert descriptors[1]["metric_key"] == "container_api_worker_bbb222_metrics"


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
        "/proc/123/net/dev": (
            "Inter-| Receive | Transmit\n"
            " face |bytes packets errs drop fifo frame compressed multicast|"
            "bytes packets errs drop fifo colls carrier compressed\n"
            " lo: 5 1 0 0 0 0 0 0 5 1 0 0 0 0 0 0\n"
            " eth0: 100 2 3 4 0 0 0 0 200 5 6 7 0 0 0 0\n"
        ),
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
        attrs={"State": {"Pid": 123}, "HostConfig": {"NanoCpus": 0}},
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
    assert metrics["network_rx_bytes"] == 100
    assert metrics["network_tx_bytes"] == 200
    assert metrics["network_rx_packets"] == 2
    assert metrics["network_tx_packets"] == 5
    assert metrics["network_rx_dropped"] == 4
    assert metrics["network_tx_dropped"] == 7
    assert metrics["network_rx_errors"] == 3
    assert metrics["network_tx_errors"] == 6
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
        "/proc/321/net/dev": "",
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
    assert metrics["cpu_percent"] == 0.0


def test_container_tick_required_read_failure_is_not_reported_as_zero(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    cgroup_path = "/test/cgroup"
    files = {
        f"{cgroup_path}/cpu.stat": "usage_usec 1\nuser_usec 1\nsystem_usec 0\n",
        "/proc/stat": "cpu  1 0 1 8\n",
    }

    def fake_open(path, *args, **kwargs):
        del args, kwargs
        if path not in files:
            raise FileNotFoundError(path)
        return StringIO(files[path])

    monkeypatch.setattr("builtins.open", fake_open)
    monkeypatch.setattr(
        "secbench.utils.docker_manager.os.path.exists",
        lambda path: True,
    )
    container = SimpleNamespace(id="abc", attrs={"HostConfig": {}})

    with pytest.raises(CgroupTelemetryError, match="memory.current"):
        benchmark.sample_container_tick(
            container,
            {"cgroup_path": cgroup_path},
        )


def test_container_tick_rejects_missing_cgroup_instead_of_returning_zeroes(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    monkeypatch.setattr("secbench.utils.docker_manager.os.path.exists", lambda path: False)
    container = SimpleNamespace(id="missing", attrs={"State": {"Pid": 0}, "HostConfig": {}})

    with pytest.raises(CgroupTelemetryError, match="Cannot collect cgroup-v2 telemetry"):
        benchmark.sample_container_tick(container)


def test_target_collection_counts_only_successful_containers(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    available = SimpleNamespace(id="available", name="available")
    unavailable = SimpleNamespace(id="unavailable", name="unavailable")

    def sample(container, previous_state):
        del previous_state
        if container is unavailable:
            raise CgroupTelemetryError("temporarily unavailable")
        return _container_tick(), {"cgroup_path": "/available"}

    recorded = []
    monkeypatch.setattr(benchmark, "sample_container_tick", sample)
    monkeypatch.setattr(
        benchmark,
        "_record_unavailable_container",
        lambda container, timestamp, error: recorded.append(
            (container.id, timestamp, str(error))
        ) or (False, "temporary"),
    )

    _collect_iterations(benchmark, monkeypatch, [available, unavailable], 1)

    sample_result = benchmark.shared_process_dict["container_metrics"][0]
    assert sample_result["available_containers"] == 1
    assert sample_result["memory_current"] == 100
    assert sample_result["network_rx_bytes"] == 1000
    assert benchmark.shared_process_dict["container_available_metrics"][0] == {
        "container_id": "available",
        "container_name": "available",
        "available": True,
        **_container_tick(),
    }
    unavailable_sample = benchmark.shared_process_dict[
        "container_unavailable_metrics"
    ][0]
    assert unavailable_sample["available"] is False
    assert unavailable_sample["memory_current"] is None
    assert len(recorded) == 1


def test_target_collection_keeps_initialized_zeroes_when_all_are_unavailable(
    tmp_path, monkeypatch
):
    benchmark = _secbench(tmp_path)
    containers = [
        SimpleNamespace(id="one", name="one"),
        SimpleNamespace(id="two", name="two"),
    ]
    monkeypatch.setattr(
        benchmark,
        "sample_container_tick",
        lambda container, previous_state: (_ for _ in ()).throw(
            CgroupTelemetryError(f"{container.id} unavailable")
        ),
    )
    failures = []
    monkeypatch.setattr(
        benchmark,
        "_record_unavailable_container",
        lambda container, timestamp, error: failures.append(container.id)
        or (False, "temporary"),
    )

    _collect_iterations(benchmark, monkeypatch, containers, 1)

    sample_result = benchmark.shared_process_dict["container_metrics"][0]
    assert sample_result["available_containers"] == 0
    assert sample_result["cpu_percent"] == 0.0
    assert sample_result["memory_current"] == 0
    assert sample_result["network_rx_bytes"] == 0
    assert failures == ["one", "two"]


def test_target_collection_clears_failed_state_before_recovery(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    container = SimpleNamespace(id="worker", name="worker")
    previous_states = []

    def sample(container_obj, previous_state):
        del container_obj
        previous_states.append(previous_state)
        if len(previous_states) == 1:
            raise CgroupTelemetryError("restart")
        return _container_tick(cpu_percent=0.0), {"cgroup_path": "/new"}

    monkeypatch.setattr(benchmark, "sample_container_tick", sample)
    monkeypatch.setattr(
        benchmark,
        "_record_unavailable_container",
        lambda container_obj, timestamp, error: (False, "restarting"),
    )

    _collect_iterations(benchmark, monkeypatch, [container], 2)

    assert previous_states == [None, None]
    samples = benchmark.shared_process_dict["container_metrics"]
    assert [sample["available_containers"] for sample in samples] == [0, 1]
    assert samples[1]["cpu_percent"] == 0.0


def test_unavailable_event_is_appended_and_removed_is_permanent(tmp_path):
    benchmark = SecBench(interval=0.01, cwd=str(tmp_path), save_to_file=True)
    benchmark._configure_analysis("availability")

    class NotFound(Exception):
        pass

    container = SimpleNamespace(
        id="abc",
        name="worker",
        reload=lambda: (_ for _ in ()).throw(NotFound("gone")),
    )
    permanent, description = benchmark._record_unavailable_container(
        container,
        1234,
        CgroupTelemetryError("missing cgroup"),
    )

    event_path = (
        tmp_path
        / "results-availability"
        / "container_unavailable-availability.jsonl"
    )
    event = json.loads(event_path.read_text(encoding="utf-8"))
    assert permanent is True
    assert "worker" in description
    assert event == {
        "sample_milliseconds": 1234,
        "container_id": "abc",
        "container_name": "worker",
        "status": "removed",
        "reason": "container_removed",
        "error": "missing cgroup",
    }


def test_permanent_container_loss_sets_error_and_stops_collection(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)
    container = SimpleNamespace(id="gone", name="worker")
    monkeypatch.setattr(
        benchmark,
        "sample_container_tick",
        lambda container_obj, previous_state: (_ for _ in ()).throw(
            CgroupTelemetryError("missing")
        ),
    )
    monkeypatch.setattr(
        benchmark,
        "_record_unavailable_container",
        lambda container_obj, timestamp, error: (
            True,
            "worker (gone): container_removed (removed)",
        ),
    )

    _collect_iterations(benchmark, monkeypatch, [container], 10)

    assert benchmark.shared_process_dict["exit_status"] == -1
    assert benchmark.shared_process_dict["terminated"] is False
    assert "worker (gone)" in benchmark.shared_process_dict["err_out"]
    assert len(benchmark.shared_process_dict["container_metrics"]) == 1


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
    monkeypatch.setattr(
        "secbench.utils.docker_manager.sample_host_metrics",
        _host_sample,
    )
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
    assert metrics["sys_cpu_percent"] == [23.5]
    assert metrics["sys_virtual_memory"] == [{"used": 4096}]
    assert "total" not in memory
    assert "usage" not in memory
    assert "rss" not in memory
    assert "cache" not in memory
    assert len(streamed_chunks) == 1
    assert streamed_chunks[0]["sys_cpu_percent"] == [23.5]
    assert streamed_chunks[0]["container_cpu_stats"]["user_seconds"] == [0.0006]
    assert streamed_chunks[0]["container_cpu_stats"]["system_seconds"] == [0.0004]
    assert metrics["metadata"]["collector_health"]["status"] == "healthy"


def test_secure_streaming_only_sends_each_sample_once(tmp_path, monkeypatch):
    benchmark = _secbench(tmp_path)  # save_to_file=False
    benchmark.streaming_mode = True
    benchmark.update_interval = 0.5
    streamed_sizes = []
    monkeypatch.setattr(benchmark, "_connect_to_AMQP", lambda: (object(), object()))

    def capture_stream(connection, channel, metrics, amqp_buffer):
        del amqp_buffer
        if metrics:
            streamed_sizes.append(len(metrics["timestamps_s"]))
        return connection, channel

    monkeypatch.setattr(benchmark, "_send_metrics_to_AMQP", capture_stream)
    monkeypatch.setattr(
        "secbench.utils.docker_manager.sample_host_metrics",
        _host_sample,
    )
    cgroup_path = "/sys/fs/cgroup/system.slice/docker-abc.scope"
    files = {
        f"{cgroup_path}/cpu.stat": "usage_usec 1000\nuser_usec 600\nsystem_usec 400\n",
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
    monkeypatch.setattr("builtins.open", lambda path, *args, **kwargs: StringIO(files[path]))
    monkeypatch.setattr(
        "secbench.utils.docker_manager.os.path.exists",
        lambda path: path == cgroup_path or path in files,
    )
    monkeypatch.setattr("secbench.utils.docker_manager.time.sleep", lambda seconds: None)
    # Every clock read advances one second, so each sample reaches the flush interval.
    clock = iter(range(1_000, 1_000_000))
    monkeypatch.setattr(
        "secbench.utils.docker_manager.time.time", lambda: float(next(clock))
    )

    class FakeContainer:
        id = "abc"
        name = "test"
        attrs = {"State": {"Pid": 123}, "HostConfig": {"NanoCpus": 0}}
        status = "running"
        reload_count = 0

        def reload(self):
            self.reload_count += 1
            if self.reload_count >= 5:
                self.status = "exited"

    benchmark.collect_container_metrics(FakeContainer(), interval=0, save_to_file=False)

    # Before the fix, each message resent all earlier samples: [1, 2, 3, ...].
    assert len(streamed_sizes) >= 2
    assert set(streamed_sizes) == {1}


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
    for key, value in _host_sample().items():
        metrics[key] = [value]

    save_csv(metrics, str(csv_path))

    with csv_path.open(newline="", encoding="utf-8") as csv_file:
        row = next(csv.DictReader(csv_file))
    assert float(row["container_cpu_user_seconds"]) == 0.0006
    assert float(row["container_cpu_system_seconds"]) == 0.0004
    assert float(row["sys_cpu_times_user"]) == 11.0
    assert float(row["sys_cpu_percent"]) == 23.5
    assert int(row["sys_virtual_memory_used"]) == 4096
    assert int(row["sys_disk_io_counters_read_bytes"]) == 8192
    assert int(row["sys_net_io_counters_bytes_sent"]) == 1024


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
    metrics = benchmark._init_metrics(
        include_container_metrics=True,
        individual_container_keys=["container_worker_1_metrics"],
    )
    metrics["sample_milliseconds"].append(1234)
    metrics["container_metrics"].append({
        "available_containers": 1,
        "cpu_percent": 10.5,
        "memory_current": 500,
        "memory_anon": 300,
    })
    metrics["aggregated_metrics"].append({
        "cpu_percent": 15.5,
        "memory_total_estimate": 700,
    })
    metrics["container_worker_1_metrics"].append({
        "container_id": "abc123",
        "container_name": "worker-1",
        "available": True,
        "cpu_percent": 10.5,
        "memory_current": 500,
    })

    benchmark._export_live_csv(metrics)
    benchmark.shared_process_dict = _plain_shared_metrics(benchmark)
    benchmark.load_metrics_from_csv()
    raw = benchmark.get_raw_results()

    assert raw["container_metrics"] == [{
        "available_containers": 1,
        "cpu_percent": 10.5,
        "memory_current": 500,
        "memory_anon": 300,
    }]
    assert raw["aggregated_metrics"] == [{
        "cpu_percent": 15.5,
        "memory_total_estimate": 700,
    }]
    assert raw["container_worker_1_metrics"] == [{
        "container_id": "abc123",
        "container_name": "worker-1",
        "available": True,
        "cpu_percent": 10.5,
        "memory_current": 500,
    }]


def test_unavailable_individual_metrics_round_trip_as_blank_values(tmp_path):
    benchmark = _secbench(tmp_path)
    benchmark._configure_analysis("unavailable_round_trip")
    container = SimpleNamespace(id="abc123", name="worker-1")
    descriptor = benchmark._individual_container_descriptors([container])[0]
    metrics = benchmark._init_metrics(
        include_container_metrics=True,
        individual_container_keys=[descriptor["metric_key"]],
    )
    metrics["sample_milliseconds"].append(1234)
    metrics[descriptor["metric_key"]].append(
        benchmark._individual_container_sample(descriptor)
    )

    benchmark._export_live_csv(metrics)
    benchmark.shared_process_dict = _plain_shared_metrics(benchmark)
    benchmark.load_metrics_from_csv()

    sample = benchmark.get_raw_results()[descriptor["metric_key"]][0]
    assert sample["available"] is False
    assert sample["memory_current"] is None
    assert sample["cpu_percent"] is None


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
    assert (
        statistics["timeseries"]["aggregated_metrics"][0]["memory_total_estimate"]
        == 3 * 1024 * 1024
    )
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
