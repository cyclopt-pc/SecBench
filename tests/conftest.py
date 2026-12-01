"""Shared pytest fixtures for SecBench test suite."""
from pathlib import Path
import os
import subprocess
import sys

import pytest

# Add the package source folder to sys.path.
repository_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(repository_root / "src"))


def pytest_sessionstart():
    """Required CI infrastructure must fail rather than skip the test suite."""
    if os.environ.get("SECBENCH_REQUIRE_DOCKER") == "1":
        is_docker_available()

@pytest.fixture
def secbench_env(tmp_path):
    """Provides a tmp dir with pre-created results subdirectory."""
    results_dir = tmp_path / "results"
    results_dir.mkdir(parents=True, exist_ok=True)
    return {"tmp_path": tmp_path, "results_dir": results_dir}

@pytest.fixture
def workloads_dir():
    """Returns the path to the workloads directory."""
    return Path(__file__).parent / "workloads"

def is_docker_available():
    try:
        result = subprocess.run(
            ["docker", "ps"], capture_output=True, text=True, timeout=5, check=False
        )
        if result.returncode == 0:
            return True
        detail = (
            result.stderr.strip()
            or result.stdout.strip()
            or f"exit status {result.returncode}"
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        detail = str(error)
    if os.environ.get("SECBENCH_REQUIRE_DOCKER") == "1":
        raise pytest.UsageError(f"Required Docker Engine is unavailable: {detail}")
    return False


def is_gvisor_available():
    """Return whether Docker exposes the gVisor ``runsc`` runtime."""
    try:
        result = subprocess.run(
            ["docker", "info", "--format", "{{json .Runtimes}}"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return result.returncode == 0 and '"runsc"' in result.stdout
    except Exception:
        return False

requires_docker = pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available"
)
