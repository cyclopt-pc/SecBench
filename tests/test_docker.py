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
from secbench.utils.docker_manager import DockerManager
from conftest import is_docker_available


class TestSecureDockerfileVersions:
    def test_benchmark_script_dispatches_to_configured_container_runtime(
        self, tmp_path, monkeypatch
    ):
        bm = SecBench(
            cwd=str(tmp_path),
            root_folder_path=str(tmp_path),
            execution_environment="docker-gvisor",
        )
        expected = (True, "Dockerfile-test", "results-test", b"logs", {})
        received = {}

        def fake_container_benchmark(**kwargs):
            received.update(kwargs)
            return expected

        monkeypatch.setattr(bm, "_benchmark_script_docker", fake_container_benchmark)

        result = bm.benchmark_script(
            language="python",
            main_script="workload.py",
            requirements_file="requirements.txt",
            analysis_id="test",
            language_version="3.9-slim",
            env_vars={"EXAMPLE": "value"},
        )

        assert result == expected
        assert received == {
            "analysis_id": "test",
            "language": "python",
            "language_version": "3.9-slim",
            "main_script": "workload.py",
            "requirements_file": "requirements.txt",
            "env_vars": {"EXAMPLE": "value"},
        }
        assert not hasattr(bm, "benchmark_script_docker")

    def test_container_script_requires_language_version(self, tmp_path):
        bm = SecBench(
            cwd=str(tmp_path),
            root_folder_path=str(tmp_path),
            execution_environment="docker",
        )
        with pytest.raises(ValueError, match="language_version"):
            bm.benchmark_script(
                language="python",
                main_script="workload.py",
                requirements_file="requirements.txt",
            )

    def test_container_script_generates_analysis_id_when_omitted(
        self, tmp_path, monkeypatch
    ):
        bm = SecBench(
            cwd=str(tmp_path),
            root_folder_path=str(tmp_path),
            execution_environment="docker",
        )
        received = {}

        def fake_container_benchmark(**kwargs):
            received.update(kwargs)
            return True, "Dockerfile", "results", b"", {}

        monkeypatch.setattr(bm, "_benchmark_script_docker", fake_container_benchmark)
        bm.benchmark_script(
            language="python",
            language_version="3.9-slim",
            main_script="workload.py",
            requirements_file="requirements.txt",
        )

        assert received["analysis_id"] == bm.analysis_id
        assert bm.analysis_id.startswith("run-")

    def test_python_below_39_is_rejected_before_docker_access(self, tmp_path, monkeypatch):
        bm = SecBench(
            cwd=str(tmp_path),
            root_folder_path=str(tmp_path),
            execution_environment="docker-gvisor",
        )
        docker_accessed = False

        def unexpected_docker_access():
            nonlocal docker_accessed
            docker_accessed = True
            raise AssertionError("Docker should not be accessed for an invalid Python version")

        monkeypatch.setattr(bm, "_require_docker", unexpected_docker_access)

        with pytest.raises(ValueError, match="Python 3.8-slim is not supported"):
            bm.benchmark_script(
                analysis_id="unsupported_python",
                language="python",
                language_version="3.8-slim",
                main_script="workload.py",
                requirements_file="requirements.txt",
            )

        assert docker_accessed is False

    @pytest.mark.parametrize("language, language_version", [("node.js", "20"), ("r", "4.5.2")])
    def test_non_python_secure_images_use_python_39_helper(
        self, tmp_path, language, language_version
    ):
        manager = DockerManager(root_folder_path=str(tmp_path))
        dockerfile = manager.create_dockerfile(
            str(tmp_path), language, language_version
        )

        contents = Path(dockerfile).read_text(encoding="utf-8")
        assert "FROM python:3.9-bookworm AS python_base" in contents
        assert "FROM python:3.8" not in contents

    @pytest.mark.parametrize("language_version", ["3.9", "3.9-slim", "3.12-bookworm"])
    def test_supported_python_secure_versions_generate(self, tmp_path, language_version):
        manager = DockerManager(root_folder_path=str(tmp_path))
        dockerfile = manager.create_dockerfile(
            str(tmp_path), "python", language_version
        )

        contents = Path(dockerfile).read_text(encoding="utf-8")
        assert f"FROM python:{language_version}" in contents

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
            execution_environment="docker",
            # Keep this functional test within common CI runner limits. The
            # production defaults intentionally remain 4 CPUs and 8 GB.
            cpu_limit=1,
            mem_limit="1g"
        )
        
        # Copy the test workloads relative to test_dir
        shutil.copy(workloads_dir / "cpu_intensive.py", test_dir / "cpu_intensive.py")
        shutil.copy(workloads_dir / "requirements.txt", test_dir / "requirements.txt")
        
        analysis_id = f"test_docker_{int(time.time())}"
        run_success, dockerfile_path, results_folder_path, container_logs, container_metrics = bm.benchmark_script(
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
        container_csv = Path(results_folder_path) / f"container_metrics-{analysis_id}.csv"
        assert container_csv.is_file()
        with container_csv.open(newline="", encoding="utf-8") as csv_file:
            rows = list(csv.DictReader(csv_file))
        assert rows
        assert "analysis_id" not in rows[0]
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
