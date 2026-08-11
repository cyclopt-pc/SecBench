import pytest
import sys
import os
import time
import csv
import subprocess
import shutil
import docker
from pathlib import Path

from secbench.secbench import SecBench
from conftest import is_docker_available

@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available")
class TestDockerOperations:
    @pytest.fixture
    def docker_test_env(self):
        workspace_root = Path(__file__).resolve().parent.parent
        test_dir = workspace_root / "tmp_test_docker"
        test_dir.mkdir(exist_ok=True)
        results_dir = test_dir / "results"
        results_dir.mkdir(exist_ok=True)
        
        yield {"test_dir": test_dir, "results_dir": results_dir, "workspace_root": workspace_root}
        
        if test_dir.exists():
            shutil.rmtree(test_dir)

    def test_python_docker_happy_path(self, docker_test_env, workloads_dir):
        test_dir = docker_test_env["test_dir"]
        workspace_root = docker_test_env["workspace_root"]
        
        bm = SecBench(
            interval=0.1,
            cwd=str(test_dir),
            root_folder_path=str(workspace_root),
            # Keep this functional test within common CI runner limits. The
            # production defaults intentionally remain 4 CPUs and 8 GB.
            cpu_limit=1,
            mem_limit="1g"
        )
        
        # Copy the test workloads relative to test_dir
        shutil.copy(workloads_dir / "cpu_intensive.py", test_dir / "cpu_intensive.py")
        shutil.copy(workloads_dir / "requirements.txt", test_dir / "requirements.txt")
        
        analysis_id = f"test_docker_{int(time.time())}"
        run_success, dockerfile_path, results_folder_path, container_logs, container_metrics = bm.benchmark_script_docker(
            analysis_id=analysis_id,
            language="python",
            language_version="3.9-slim",
            main_script="cpu_intensive.py",
            requirements_file="requirements.txt"
        )
        
        assert run_success is True
        assert dockerfile_path is not None
        assert results_folder_path is not None
        cpu = container_metrics["container_cpu_stats"]
        assert "user_seconds" in cpu
        assert "system_seconds" in cpu
        memory = container_metrics["container_memory_stats"]
        assert "current" in memory
        assert "anon" in memory
        assert "file" in memory
        assert "usage" not in memory
        assert "rss" not in memory
        assert "cache" not in memory
        assert "total" not in memory

        # Periodic exports intentionally clear the in-memory buffer, so a
        # short workload may return an empty final chunk. The persisted CSV is
        # the complete container-telemetry result in save-to-file mode.
        container_csv = Path(results_folder_path) / "container_metrics.csv"
        assert container_csv.is_file()
        with container_csv.open(newline="", encoding="utf-8") as csv_file:
            rows = list(csv.DictReader(csv_file))
        assert rows
        assert rows[0]["container_cpu_user_seconds"] != ""
        assert rows[0]["container_cpu_system_seconds"] != ""
        assert rows[0]["container_memory_current"] != ""
        
        success, stats, meta = bm.load_docker_results(results_folder_path, analysis_id)
        assert success is True
        assert "RESULT:" in meta["std_out"]

    def test_hybrid_pid_plus_container(self, docker_test_env, workloads_dir):
        test_dir = docker_test_env["test_dir"]
        client = docker.from_env()

        # Start a simple container doing sleep
        container = client.containers.run(
            "python:3.9-slim",
            ["python3", "-c", "import time; time.sleep(5)"],
            detach=True
        )

        try:
            bm = SecBench(interval=0.1, save_to_file=False, cwd=str(test_dir))
            
            # Spawn a host background process
            proc = subprocess.Popen([sys.executable, str(workloads_dir / "cpu_intensive.py")])
            
            try:
                results = bm.benchmark_hybrid(pids=[proc.pid], containers=[container])
                assert results is not None
                assert len(results["sample_milliseconds"]) > 0
                assert len(results["container_metrics"]) == len(results["sample_milliseconds"])
                assert len(results["aggregated_metrics"]) == len(results["sample_milliseconds"])
                assert "memory_current" in results["container_metrics"][0]
                assert "memory_total_estimate" in results["aggregated_metrics"][0]
                assert "container_mem_vms" not in results["container_metrics"][0]
                for process_memory, container_sample, aggregate_sample in zip(
                    results["memory_values"],
                    results["container_metrics"],
                    results["aggregated_metrics"],
                ):
                    assert aggregate_sample["memory_total_estimate"] == (
                        process_memory["pss"] + container_sample["memory_current"]
                    )
                    assert aggregate_sample["memory_swap"] == (
                        process_memory["swap"] + container_sample["memory_swap"]
                    )
            finally:
                proc.kill()
                proc.wait()
        finally:
            container.remove(force=True)

    def test_hybrid_containers_only(self, docker_test_env):
        test_dir = docker_test_env["test_dir"]
        client = docker.from_env()

        container = client.containers.run(
            "python:3.9-slim",
            ["python3", "-c", "import time; time.sleep(5)"],
            detach=True
        )

        try:
            bm = SecBench(interval=0.05, save_to_file=False, cwd=str(test_dir))
            results = bm.benchmark_hybrid(
                pids=[],
                containers=[container],
                duration=0.3,
            )
            assert results is not None
            assert len(results["sample_milliseconds"]) > 0
            assert len(results["container_metrics"]) == len(results["sample_milliseconds"])
        finally:
            container.remove(force=True)

    def test_container_tick_matches_live_cgroup_sources(self, docker_test_env):
        """Compare a real tick with the cgroup-v2 files it claims to expose."""
        client = docker.from_env()
        container = client.containers.run(
            "python:3.9-slim",
            [
                "python3",
                "-c",
                "import time; allocation=bytearray(32*1024*1024); time.sleep(10)",
            ],
            detach=True,
        )

        try:
            time.sleep(0.5)
            bm = SecBench(
                interval=0.05,
                save_to_file=False,
                cwd=str(docker_test_env["test_dir"]),
            )
            metrics, state = bm.sample_container_tick(container)
            cgroup_path = state["cgroup_path"]
            assert cgroup_path is not None

            def read_int(filename):
                with open(os.path.join(cgroup_path, filename), encoding="utf-8") as source:
                    return int(source.read().strip())

            memory_stat = {}
            with open(os.path.join(cgroup_path, "memory.stat"), encoding="utf-8") as source:
                for line in source:
                    key, value = line.split()
                    memory_stat[key] = int(value)

            # memory.current and memory.stat can move slightly between adjacent
            # reads, so allow a small scheduling/allocation tolerance.
            tolerance = 4 * 1024 * 1024
            assert abs(metrics["memory_current"] - read_int("memory.current")) <= tolerance
            assert abs(metrics["memory_anon"] - memory_stat["anon"]) <= tolerance
            assert abs(metrics["memory_file"] - memory_stat["file"]) <= tolerance
            assert metrics["memory_swap"] == read_int("memory.swap.current")
            assert metrics["tasks_current"] == read_int("pids.current")
        finally:
            container.remove(force=True)
