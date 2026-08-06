import pytest
import sys
import os
import time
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
            root_folder_path=str(workspace_root)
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
            finally:
                proc.kill()
                proc.wait()
        finally:
            container.remove(force=True)

    def test_hybrid_containers_only(self, docker_test_env, monkeypatch):
        test_dir = docker_test_env["test_dir"]
        client = docker.from_env()

        container = client.containers.run(
            "python:3.9-slim",
            ["python3", "-c", "import time; time.sleep(5)"],
            detach=True
        )

        try:
            bm = SecBench(interval=0.1, save_to_file=False, cwd=str(test_dir))
            
            # Interrupt the hybrid monitoring loop immediately with keyboard interrupt
            def mock_sleep(secs):
                raise KeyboardInterrupt()
            monkeypatch.setattr(time, "sleep", mock_sleep)
            
            results = bm.benchmark_hybrid(pids=[], containers=[container])
            assert results is not None
        finally:
            container.remove(force=True)
