"""Shared pytest fixtures for SecBench test suite."""
from pathlib import Path
import subprocess
import sys

import pytest

# Add the package root to sys.path.
repository_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(repository_root))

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
        # A nonzero exit status means Docker is unavailable; inspect it below.
        res = subprocess.run(["docker", "ps"], capture_output=True, timeout=5, check=False)
        return res.returncode == 0
    except Exception:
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
