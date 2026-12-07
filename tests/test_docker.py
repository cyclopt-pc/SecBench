# Tests intentionally exercise internal Docker helpers to verify runtime
# configuration and validation.
# pylint: disable=protected-access

import csv
import importlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time

import docker
import pytest

from conftest import is_docker_available, is_gvisor_available
from secbench.secbench import SecBench
from secbench.utils.docker_manager import DockerManager


class TestSecureDockerfileVersions:
    def test_outer_container_timeout_includes_finalization_grace(
        self, tmp_path, monkeypatch
    ):
        bm = SecBench(
            cwd=str(tmp_path),
            execution_environment="docker-gvisor",
            process_timeout=500,
        )
        image = object()
        container = object()
        received = {}

        monkeypatch.setattr(bm, "_require_docker", object)
        monkeypatch.setattr(
            bm, "build_docker_image",
            lambda analysis_id, path, context_path: image
        )
        context = tmp_path / "build-context"
        context.mkdir()
        dockerfile = context / "Dockerfile-grace-test"
        dockerfile.write_text("FROM scratch\n", encoding="utf-8")

        def fake_run(_current_image, _output, _analysis_id, timeout, _env_vars):
            received["timeout"] = timeout
            return True, container, b"logs", {}

        monkeypatch.setattr(bm, "run_docker_container", fake_run)
        monkeypatch.setattr(bm, "remove_docker_container", lambda value: None)
        monkeypatch.setattr(bm, "remove_docker_image", lambda value: None)

        bm._run_docker_benchmark(
            "grace-test", str(dockerfile), str(tmp_path / "results"), {}, str(context)
        )

        assert received["timeout"] == 560
        assert bm.CONTAINER_TIMEOUT_GRACE_SECONDS == 60

    def test_benchmark_command_dispatches_to_configured_container_runtime(
        self, tmp_path, monkeypatch
    ):
        bm = SecBench(
            cwd=str(tmp_path),
            execution_environment="docker-gvisor",
        )
        expected = (True, "Dockerfile-command", "results-command", b"logs", {})
        received = {}

        def fake_container_benchmark(**kwargs):
            received.update(kwargs)
            return expected

        monkeypatch.setattr(bm, "_benchmark_command_docker", fake_container_benchmark)

        result = bm.benchmark_command(
            command="./bin/application --input data.json",
            analysis_id="command-test",
            setup_script="setup.sh",
            env_vars={"APP_VALUE": "example"},
        )

        assert result == expected
        assert received == {
            "command": "./bin/application --input data.json",
            "analysis_id": "command-test",
            "setup_script": "setup.sh",
            "env_vars": {"APP_VALUE": "example"},
        }

    def test_host_command_rejects_setup_script(self, tmp_path):
        bm = SecBench(cwd=str(tmp_path), execution_environment="host")

        with pytest.raises(ValueError, match="only for Docker or gVisor"):
            bm.benchmark_command("echo test", setup_script="setup.sh")

    @pytest.mark.parametrize("setup_script", ["/tmp/setup.sh", "../setup.sh"])
    def test_container_command_rejects_setup_outside_workspace(
        self, tmp_path, setup_script
    ):
        bm = SecBench(
            cwd=str(tmp_path),
            execution_environment="docker",
        )

        with pytest.raises(ValueError, match="setup_script"):
            bm._validate_setup_script(setup_script)

    def test_command_template_uses_fixed_python_and_build_time_setup(self, tmp_path):
        manager = DockerManager()
        dockerfile = manager.create_dockerfile(
            str(tmp_path),
            "command",
            "3.12-bookworm",
            paths=[
                {"source": "secbench", "target": "."},
                {"source": "experiment", "target": "./experiment"},
            ],
            env_variables={"BENCHMARK_MODE": "command"},
            template_name="Dockerfile-command.j2",
            template_variables={
                "setup_script": "setup.sh",
                "execution_folder_name": "experiment",
            },
        )

        contents = Path(dockerfile).read_text(encoding="utf-8")
        assert "FROM python:3.12-bookworm" in contents
        assert 'ENV BENCHMARK_MODE="command"' in contents
        assert 'COPY ["experiment", "./experiment"]' in contents
        assert 'RUN cd "experiment" && sh "setup.sh"' in contents
        assert "trap forward_stop TERM INT" in contents
        assert 'kill -TERM \\"$secbench_pid\\"' in contents
        assert "python3 secbench.py &" in contents
        assert 'wait \\"$secbench_pid\\"' in contents

    def test_internal_command_environment_cannot_be_overridden(self, tmp_path):
        bm = SecBench(cwd=str(tmp_path), execution_environment="docker")

        environment = bm._docker_runtime_environment(
            {
                "BENCHMARK_MODE": "script",
                "BENCHMARK_COMMAND": "wrong-command",
                "APP_VALUE": "kept",
            },
            "command",
            command="./application",
        )

        assert environment["BENCHMARK_MODE"] == "command"
        assert environment["BENCHMARK_COMMAND"] == "./application"
        assert environment["APP_VALUE"] == "kept"

    def test_streaming_container_environment_uses_expiration_not_queue_name(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("AMQP_URL", "amqp://rabbitmq.example/vhost")
        monkeypatch.setenv("QUEUE_NAME", "legacy-name")
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", "75")
        bm = SecBench(
            cwd=str(tmp_path),
            execution_environment="docker",
            streaming_mode=True,
        )
        bm._configure_analysis("container-stream")

        environment = bm._docker_runtime_environment({}, "script")

        assert environment["AMQP_URL"] == "amqp://rabbitmq.example/vhost"
        assert environment["QUEUE_EXPIRATION_MINUTES"] == "75"
        assert "QUEUE_NAME" not in environment

    def test_container_main_selects_command_mode(self, tmp_path, monkeypatch):
        secbench_module = importlib.import_module("secbench.secbench")
        calls = []

        class FakeSecBench:
            def __init__(self, **kwargs):
                calls.append(("init", kwargs))

            def benchmark_command(self, command, analysis_id=None):
                calls.append(("command", command, analysis_id))
                return {"exit_status": 0}

            def benchmark_script(self, *_args, **_kwargs):
                raise AssertionError("script mode must not run")

            def load_metrics_from_csv(self):
                calls.append(("load",))

            def get_statistics_basic(self, with_raw=False):
                return {"with_raw": with_raw}

            def get_metadata(self):
                return {"exit_status": 0}

        monkeypatch.setattr(secbench_module, "SecBench", FakeSecBench)
        monkeypatch.setenv("BENCHMARK_MODE", "command")
        monkeypatch.setenv("BENCHMARK_COMMAND", "./application --value quoted")
        monkeypatch.setenv("ANALYSIS_ID", "inner-command")
        monkeypatch.setenv("EXPERIMENT_WORKDIR", str(tmp_path))
        monkeypatch.setenv("RESULTS_FOLDER", str(tmp_path / "results"))
        monkeypatch.setenv("PROCESS_TIMEOUT", "30")
        monkeypatch.setenv("PROCESS_WARNING_TIMEOUT", "10")

        secbench_module.main()

        assert ("command", "./application --value quoted", "inner-command") in calls
        assert (tmp_path / "results" / "statistics-inner-command.json").is_file()
        assert (tmp_path / "results" / "metadata-inner-command.json").is_file()

    def test_container_main_preserves_metadata_on_failed_execution(
        self, tmp_path, monkeypatch
    ):
        secbench_module = importlib.import_module("secbench.secbench")
        received = {}

        class FakeSecBench:
            def __init__(self, **_kwargs):
                pass

            def benchmark_command(self, command, analysis_id=None):
                received.update(command=command, analysis_id=analysis_id)
                return {"exit_status": -1}

            def benchmark_script(self, *_args, **_kwargs):
                raise AssertionError("script mode must not run")

            def load_metrics_from_csv(self):
                raise AssertionError("failed executions must not load metrics")

            def get_metadata(self):
                return {
                    "execution_start": 100,
                    "execution_end": 200,
                    "exit_status": -1,
                    "terminated": True,
                    "std_out": "partial output",
                    "err_out": "timed out",
                }

        results_folder = tmp_path / "results"
        monkeypatch.setattr(secbench_module, "SecBench", FakeSecBench)
        monkeypatch.setenv("BENCHMARK_MODE", "command")
        monkeypatch.setenv("BENCHMARK_COMMAND", "./application")
        monkeypatch.setenv("ANALYSIS_ID", "failed-inner-command")
        monkeypatch.setenv("EXPERIMENT_WORKDIR", str(tmp_path))
        monkeypatch.setenv("RESULTS_FOLDER", str(results_folder))
        monkeypatch.setenv("PROCESS_TIMEOUT", "30")
        monkeypatch.setenv("PROCESS_WARNING_TIMEOUT", "10")
        monkeypatch.setenv("SAVE_TO_FILE", "1")

        secbench_module.main()

        assert received == {"command": "./application", "analysis_id": "failed-inner-command"}
        metadata = json.loads(
            (results_folder / "metadata-failed-inner-command.json").read_text(
                encoding="utf-8"
            )
        )
        assert metadata["exit_status"] == -1
        assert metadata["terminated"] is True
        assert metadata["std_out"] == "partial output"
        assert metadata["err_out"] == "timed out"
        assert not (
            results_folder / "statistics-failed-inner-command.json"
        ).exists()

    def test_benchmark_script_dispatches_to_configured_container_runtime(
        self, tmp_path, monkeypatch
    ):
        bm = SecBench(
            cwd=str(tmp_path),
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
        manager = DockerManager()
        dockerfile = manager.create_dockerfile(
            str(tmp_path), language, language_version
        )

        contents = Path(dockerfile).read_text(encoding="utf-8")
        assert "FROM python:3.9-bookworm AS python_base" in contents
        assert "FROM python:3.8" not in contents

    @pytest.mark.parametrize("language_version", ["3.9", "3.9-slim", "3.12-bookworm", "3.14-slim"])
    def test_supported_python_secure_versions_generate(self, tmp_path, language_version):
        manager = DockerManager()
        dockerfile = manager.create_dockerfile(
            str(tmp_path), "python", language_version
        )

        contents = Path(dockerfile).read_text(encoding="utf-8")
        assert f"FROM python:{language_version}" in contents
        assert "trap forward_stop TERM INT" in contents
        assert 'kill -TERM \\"$secbench_pid\\"' in contents
        assert "python3 secbench.py &" in contents

    @pytest.mark.parametrize("template_name", ["Dockerfile-python.j2", "Dockerfile-command.j2"])
    def test_dockerfile_supports_workspace_names_with_spaces(self, tmp_path, template_name):
        manager = DockerManager()
        dockerfile = manager.create_dockerfile(
            str(tmp_path),
            "python" if template_name == "Dockerfile-python.j2" else "command",
            "3.12-bookworm",
            paths=[
                {"source": "secbench", "target": "."},
                {"source": "my project", "target": "./my project"},
            ],
            env_variables={},
            template_name=template_name,
            template_variables={"setup_script": None, "execution_folder_name": "my project"},
        )

        contents = Path(dockerfile).read_text(encoding="utf-8")
        assert 'COPY ["my project", "./my project"]' in contents
        # Quoted so that chown also returns ownership for folders with spaces.
        assert '\\"${RESULTS_FOLDER}\\"' in contents

    def test_container_script_builds_from_temporary_context(self, tmp_path, monkeypatch):
        secbench_module = importlib.import_module("secbench.secbench")
        package = tmp_path / "package"
        (package / "utils").mkdir(parents=True)
        (package / "secbench.py").write_text("# runner\n", encoding="utf-8")
        (package / "requirements_secbench_docker.txt").write_text("psutil\n", encoding="utf-8")
        (package / ".env").write_text("AMQP_URL=amqp://secret\n", encoding="utf-8")
        monkeypatch.setattr(secbench_module, "PACKAGE_DIR", str(package))

        # A workload outside any SecBench checkout, with its script in a subfolder.
        workload = tmp_path / "outside" / "myapp"
        (workload / "src").mkdir(parents=True)
        (workload / "src" / "main.py").write_text("print('hi')\n", encoding="utf-8")
        (workload / "requirements.txt").write_text("", encoding="utf-8")
        (workload / "results-old").mkdir()
        (workload / "Dockerfile-old").write_text("FROM scratch\n", encoding="utf-8")

        bm = SecBench(cwd=str(workload), execution_environment="docker")
        captured = {}

        def fake_run(analysis_id, dockerfile_path, results_folder_path, env_vars,
                     context_path=None):
            del analysis_id, env_vars
            captured["dockerfile"] = Path(dockerfile_path)
            captured["context"] = Path(context_path)
            return True, dockerfile_path, results_folder_path, b"", {}

        monkeypatch.setattr(bm, "_run_docker_benchmark", fake_run)

        bm.benchmark_script(
            language="python",
            language_version="3.12",
            main_script="src/main.py",
            requirements_file="requirements.txt",
            analysis_id="context-test",
        )

        context = captured["context"]
        try:
            assert captured["dockerfile"].parent == context
            assert (context / "secbench" / "secbench.py").is_file()
            assert (context / "secbench" / "requirements_secbench_docker.txt").is_file()
            assert not (context / "secbench" / ".env").exists()
            assert (context / "myapp" / "src" / "main.py").is_file()
            assert not (context / "myapp" / "results-old").exists()
            assert not (context / "myapp" / "Dockerfile-old").exists()
            contents = captured["dockerfile"].read_text(encoding="utf-8")
            assert 'ENV EXPERIMENT_FILE="./myapp/src/main.py"' in contents
            assert 'ENV REQUIREMENTS_FILE="./myapp/requirements.txt"' in contents
            assert 'COPY ["secbench", "."]' in contents
            assert 'COPY ["myapp", "./myapp"]' in contents
            assert 'COPY ["requirements_secbench_docker.txt"' not in contents
            assert "COPY requirements_secbench_docker.txt" not in contents
        finally:
            shutil.rmtree(context, ignore_errors=True)

    @pytest.mark.parametrize("main_script", ["../other.py", "/etc/hostname"])
    def test_container_script_rejects_paths_outside_cwd(
        self, tmp_path, monkeypatch, main_script
    ):
        bm = SecBench(cwd=str(tmp_path), execution_environment="docker")

        def unexpected_docker_access():
            raise AssertionError("Docker should not be accessed")

        monkeypatch.setattr(bm, "_require_docker", unexpected_docker_access)

        with pytest.raises(ValueError, match="main_script must be inside cwd"):
            bm.benchmark_script(
                language="python",
                language_version="3.12",
                main_script=main_script,
                requirements_file="requirements.txt",
                analysis_id="outside-path",
            )

    def test_container_rejects_workspace_named_like_secbench_files(self, tmp_path):
        workload = tmp_path / "utils"
        workload.mkdir()
        bm = SecBench(cwd=str(workload), execution_environment="docker")

        with pytest.raises(ValueError, match="clashes with SecBench files"):
            bm._docker_workspace()

    def test_run_keeps_dockerfile_in_results_and_removes_build_folder(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("UPDATE_INTERVAL", "7")
        bm = SecBench(cwd=str(tmp_path), execution_environment="docker")
        context = tmp_path / "build-context"
        context.mkdir()
        dockerfile = context / "Dockerfile-keep"
        dockerfile.write_text("FROM scratch\n", encoding="utf-8")
        results = tmp_path / "results-keep"
        received = {}

        def fake_build(analysis_id, path, context_path=None):
            del analysis_id, path
            received["context_path"] = context_path
            return object()

        monkeypatch.setattr(bm, "_require_docker", object)
        monkeypatch.setattr(bm, "build_docker_image", fake_build)
        monkeypatch.setattr(
            bm, "run_docker_container", lambda *args: (True, object(), b"logs", {})
        )
        monkeypatch.setattr(bm, "remove_docker_container", lambda value: None)
        monkeypatch.setattr(bm, "remove_docker_image", lambda value: None)

        result = bm._run_docker_benchmark(
            "keep", str(dockerfile), str(results), {}, context_path=str(context)
        )

        assert received["context_path"] == str(context)
        assert result[1] == str(results / "Dockerfile-keep")
        assert (results / "Dockerfile-keep").read_text(encoding="utf-8") == "FROM scratch\n"
        assert not context.exists()
        assert bm.update_interval == 7

    def test_container_environment_passes_update_interval(self, tmp_path, monkeypatch):
        monkeypatch.setenv("UPDATE_INTERVAL", "7")
        bm = SecBench(cwd=str(tmp_path), execution_environment="docker")

        environment = bm._docker_runtime_environment({}, "script")

        assert environment["UPDATE_INTERVAL"] == "7"


class TestDockerCtrlC:
    def test_ctrl_c_stops_container_gracefully(self, tmp_path, monkeypatch):
        """Ctrl+C must stop the container with SIGTERM so SecBench inside it
        saves its data, instead of letting cleanup force-remove it."""
        manager = DockerManager()
        stop_calls = []

        class FakeContainer:
            id = "fake-container"

            def wait(self, timeout=None):
                raise KeyboardInterrupt()

            def stop(self, timeout=None):
                stop_calls.append(timeout)

        container = FakeContainer()
        client = type("FakeClient", (), {})()
        client.containers = type("FakeContainers", (), {
            "run": lambda _self, **_kwargs: container,
        })()
        monkeypatch.setattr(manager, "_require_docker", lambda: client)

        metrics_stopped = threading.Event()

        def fake_collect(_container, interval=0.1, stop_event=None, output_folder=None):
            stop_event.wait(5)
            metrics_stopped.set()
            return {"samples": []}

        monkeypatch.setattr(manager, "collect_container_metrics", fake_collect)
        monkeypatch.setattr(
            manager, "get_container_metadata", lambda _container, _timed_out=False: (True, b"logs")
        )
        image = type("FakeImage", (), {"id": "fake-image"})()

        try:
            run_success, returned, logs, metrics = manager.run_docker_container(
                image, str(tmp_path / "results"), "ctrlc", timeout=60
            )
        except KeyboardInterrupt:
            # Fail this test instead of aborting the whole pytest session.
            pytest.fail("Ctrl+C escaped run_docker_container without stopping the container")

        assert stop_calls == [30]
        assert run_success is False
        assert returned is container
        assert logs == b"logs"
        assert metrics_stopped.is_set()
        assert metrics == {"samples": []}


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

    @pytest.mark.parametrize(
        "execution_environment",
        [
            "docker",
            pytest.param(
                "docker-gvisor",
                marks=pytest.mark.skipif(
                    not is_gvisor_available(),
                    reason="gVisor runsc is not registered with Docker",
                ),
            ),
        ],
    )
    def test_python_docker_happy_path(
        self, docker_test_env, workloads_dir, execution_environment
    ):
        test_dir = docker_test_env["test_dir"]
        workspace_root = docker_test_env["workspace_root"]

        bm = SecBench(
            interval=0.1,
            cwd=str(test_dir),
            execution_environment=execution_environment,
            # Keep this functional test within common CI runner limits. The
            # production defaults intentionally remain 4 CPUs and 8 GB.
            cpu_limit=1,
            mem_limit="1g"
        )

        # Copy the test workloads relative to test_dir
        shutil.copy(workloads_dir / "cpu_intensive.py", test_dir / "cpu_intensive.py")
        shutil.copy(workloads_dir / "requirements.txt", test_dir / "requirements.txt")

        runtime_name = execution_environment.replace("-", "_")
        analysis_id = f"test_script_{runtime_name}_{int(time.time())}"
        (
            run_success, dockerfile_path, results_folder_path,
            _container_logs, container_metrics
        ) = bm.benchmark_script(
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

        success, _stats, meta = bm.load_docker_results(results_folder_path, analysis_id)
        assert success is True
        assert "RESULT:" in meta["std_out"]

    @pytest.mark.parametrize(
        "execution_environment",
        [
            "docker",
            pytest.param(
                "docker-gvisor",
                marks=pytest.mark.skipif(
                    not is_gvisor_available(),
                    reason="gVisor runsc is not registered with Docker",
                ),
            ),
        ],
    )
    def test_command_docker_without_setup(
        self, docker_test_env, execution_environment
    ):
        test_dir = docker_test_env["test_dir"]
        workspace_root = docker_test_env["workspace_root"]
        runtime_name = execution_environment.replace("-", "_")
        analysis_id = f"test_command_no_setup_{runtime_name}_{int(time.time())}"
        bm = SecBench(
            interval=0.1,
            cwd=str(test_dir),
            execution_environment=execution_environment,
            cpu_limit=1,
            mem_limit="1g",
        )

        run_success, _, results_folder, _, _ = bm.benchmark_command(
            'python3 -c "import time; print(456); time.sleep(1)"',
            analysis_id=analysis_id,
        )

        results_path = Path(results_folder)
        metadata = json.loads(
            (results_path / f"metadata-{analysis_id}.json").read_text(
                encoding="utf-8"
            )
        )
        assert run_success is True
        assert metadata["exit_status"] == 0
        assert metadata["std_out"].strip() == "456"
        assert (results_path / f"live_metrics-{analysis_id}.csv").is_file()
        assert (results_path / f"container_metrics-{analysis_id}.csv").is_file()
        assert (results_path / f"statistics-{analysis_id}.json").is_file()

    @pytest.mark.parametrize(
        "execution_environment",
        [
            "docker",
            pytest.param(
                "docker-gvisor",
                marks=pytest.mark.skipif(
                    not is_gvisor_available(),
                    reason="gVisor runsc is not registered with Docker",
                ),
            ),
        ],
    )
    def test_command_docker_with_setup_script(
        self, docker_test_env, execution_environment
    ):
        test_dir = docker_test_env["test_dir"]
        workspace_root = docker_test_env["workspace_root"]
        workload = test_dir / "command_workload.sh"
        setup = test_dir / "setup.sh"
        workload.write_text(
            "#!/bin/sh\nset -eu\n"
            "test \"$1\" = \"quoted value\"\n"
            "test \"$APP_VALUE\" = \"from-user\"\n"
            "echo COMMAND_RESULT\nsleep 1\n",
            encoding="utf-8",
        )
        setup.write_text(
            "#!/bin/sh\nset -eu\nchmod +x ./command_workload.sh\n",
            encoding="utf-8",
        )

        runtime_name = execution_environment.replace("-", "_")
        analysis_id = f"test_command_{runtime_name}_{int(time.time())}"
        bm = SecBench(
            interval=0.1,
            cwd=str(test_dir),
            execution_environment=execution_environment,
            cpu_limit=1,
            mem_limit="1g",
        )

        run_success, dockerfile_path, results_folder, logs, _ = (
            bm.benchmark_command(
                "./command_workload.sh 'quoted value'",
                analysis_id=analysis_id,
                setup_script="setup.sh",
                env_vars={"APP_VALUE": "from-user"},
            )
        )

        results_path = Path(results_folder)
        metadata_path = results_path / f"metadata-{analysis_id}.json"
        live_csv = results_path / f"live_metrics-{analysis_id}.csv"
        container_csv = results_path / f"container_metrics-{analysis_id}.csv"
        statistics_path = results_path / f"statistics-{analysis_id}.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))

        assert run_success is True
        assert Path(dockerfile_path).is_file()
        assert b"Installing" not in (logs or b"")
        assert metadata["exit_status"] == 0
        assert "COMMAND_RESULT" in metadata["std_out"]
        assert live_csv.is_file()
        assert container_csv.is_file()
        assert statistics_path.is_file()

    @pytest.mark.parametrize(
        "execution_environment",
        [
            "docker",
            pytest.param(
                "docker-gvisor",
                marks=pytest.mark.skipif(
                    not is_gvisor_available(),
                    reason="gVisor runsc is not registered with Docker",
                ),
            ),
        ],
    )
    def test_script_outside_repository_in_subfolder(
        self, tmp_path, workloads_dir, execution_environment
    ):
        # The workload lives outside the SecBench checkout, in a folder with a space.
        workload = tmp_path / "outside workload"
        (workload / "src").mkdir(parents=True)
        shutil.copy(workloads_dir / "cpu_intensive.py", workload / "src" / "cpu_intensive.py")
        shutil.copy(workloads_dir / "requirements.txt", workload / "requirements.txt")
        runtime_name = execution_environment.replace("-", "_")
        analysis_id = f"test_outside_{runtime_name}_{int(time.time())}"
        bm = SecBench(
            interval=0.1,
            cwd=str(workload),
            execution_environment=execution_environment,
            cpu_limit=1,
            mem_limit="1g",
        )

        run_success, dockerfile_path, results_folder, _logs, _metrics = bm.benchmark_script(
            analysis_id=analysis_id,
            language="python",
            language_version="3.9-slim",
            main_script="src/cpu_intensive.py",
            requirements_file="requirements.txt",
        )

        assert run_success is True
        assert Path(dockerfile_path).resolve().parent == Path(results_folder).resolve()
        assert not list(workload.glob("Dockerfile-*"))
        success, _stats, meta = bm.load_docker_results(results_folder, analysis_id)
        assert success is True
        assert "RESULT:" in meta["std_out"]
        # The container returns ownership of its results to the host user.
        live_csv = Path(results_folder) / f"live_metrics-{analysis_id}.csv"
        assert live_csv.stat().st_uid == os.getuid()

    @pytest.mark.parametrize(
        "execution_environment",
        [
            "docker",
            pytest.param(
                "docker-gvisor",
                marks=pytest.mark.skipif(
                    not is_gvisor_available(),
                    reason="gVisor runsc is not registered with Docker",
                ),
            ),
        ],
    )
    def test_command_in_folder_with_spaces(self, tmp_path, execution_environment):
        workload = tmp_path / "my project"
        workload.mkdir()
        (workload / "run me.py").write_text("print('SPACES_OK')\n", encoding="utf-8")
        runtime_name = execution_environment.replace("-", "_")
        analysis_id = f"test_spaces_{runtime_name}_{int(time.time())}"
        bm = SecBench(
            interval=0.1,
            cwd=str(workload),
            execution_environment=execution_environment,
            cpu_limit=1,
            mem_limit="1g",
        )

        run_success, _, results_folder, _, _ = bm.benchmark_command(
            "python3 'run me.py'", analysis_id=analysis_id
        )

        metadata_path = Path(results_folder) / f"metadata-{analysis_id}.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        assert run_success is True
        assert metadata["exit_status"] == 0
        assert "SPACES_OK" in metadata["std_out"]
        assert metadata_path.stat().st_uid == os.getuid()

    def test_node_script_in_subfolder_docker(self, tmp_path):
        # package.json at the project root, script in src/: npm installs at the root.
        project = tmp_path / "node app"
        (project / "src").mkdir(parents=True)
        (project / "mylib").mkdir()
        (project / "package.json").write_text(
            '{"name": "app", "version": "1.0.0", '
            '"dependencies": {"mylib": "file:./mylib"}}',
            encoding="utf-8",
        )
        (project / "mylib" / "package.json").write_text(
            '{"name": "mylib", "version": "1.0.0", "main": "index.js"}', encoding="utf-8"
        )
        (project / "mylib" / "index.js").write_text(
            "module.exports = () => 'from mylib';\n", encoding="utf-8"
        )
        (project / "src" / "index.js").write_text(
            "console.log(require('mylib')());\n", encoding="utf-8"
        )
        analysis_id = f"test_node_{int(time.time())}"
        bm = SecBench(
            interval=0.1,
            cwd=str(project),
            execution_environment="docker",
            cpu_limit=1,
            mem_limit="1g",
        )

        run_success, _, results_folder, logs, _ = bm.benchmark_script(
            analysis_id=analysis_id,
            language="node.js",
            language_version="20",
            main_script="src/index.js",
            requirements_file="package.json",
            env_vars={"NPM_CONFIG_AUDIT": "false", "NPM_CONFIG_FUND": "false"},
        )

        metadata = json.loads(
            (Path(results_folder) / f"metadata-{analysis_id}.json").read_text(encoding="utf-8")
        )
        assert run_success is True, logs
        assert metadata["exit_status"] == 0, metadata["err_out"]
        assert "from mylib" in metadata["std_out"]

    def test_targets_pid_plus_container(self, docker_test_env, workloads_dir):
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
                results = bm.benchmark_targets(pids=[proc.pid], containers=[container])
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

    def test_targets_containers_only(self, docker_test_env):
        test_dir = docker_test_env["test_dir"]
        client = docker.from_env()

        container = client.containers.run(
            "python:3.9-slim",
            ["python3", "-c", "import time; time.sleep(5)"],
            detach=True
        )

        try:
            bm = SecBench(interval=0.05, save_to_file=False, cwd=str(test_dir))
            results = bm.benchmark_targets(
                pids=[],
                containers=[container],
                duration=0.3,
            )
            assert results is not None
            assert len(results["sample_milliseconds"]) > 0
            assert len(results["container_metrics"]) == len(results["sample_milliseconds"])
        finally:
            container.remove(force=True)

    def test_target_container_stop_start_recovers_same_identity(self, docker_test_env):
        test_dir = docker_test_env["test_dir"]
        client = docker.from_env()
        container = client.containers.run(
            "python:3.9-slim",
            ["python3", "-c", "import time; time.sleep(30)"],
            name=f"secbench-restart-{time.time_ns()}",
            detach=True,
        )
        transition_errors = []

        def restart_container():
            try:
                time.sleep(0.3)
                container.stop(timeout=0)
                time.sleep(0.4)
                container.start()
            except Exception as error:  # Surface lifecycle failures in the test thread.
                transition_errors.append(error)

        transition = threading.Thread(target=restart_container)
        transition.start()
        try:
            benchmark = SecBench(interval=0.05, save_to_file=True, cwd=str(test_dir))
            results = benchmark.benchmark_targets(
                containers=[container],
                duration=1.6,
                analysis_id="container-restart",
            )
            transition.join(timeout=5)

            assert not transition.is_alive()
            assert transition_errors == []
            assert results["exit_status"] == 0

            results_path = test_dir / "results-container-restart"
            with (
                results_path / "live_metrics-container-restart.csv"
            ).open(newline="", encoding="utf-8") as csv_file:
                rows = list(csv.DictReader(csv_file))

            available = [
                int(row["container_metrics_available_containers"])
                for row in rows
            ]
            assert 0 in available
            recovery_index = next(
                index
                for index in range(1, len(available))
                if available[index - 1] == 0 and available[index] == 1
            )
            assert float(
                rows[recovery_index]["container_metrics_cpu_percent"]
            ) == 0.0

            event_path = (
                results_path / "container_unavailable-container-restart.jsonl"
            )
            events = [
                json.loads(line)
                for line in event_path.read_text(encoding="utf-8").splitlines()
            ]
            assert events
            assert {event["container_id"] for event in events} == {container.id}
            assert all(event["status"] != "removed" for event in events)
        finally:
            transition.join(timeout=5)
            try:
                container.remove(force=True)
            except docker.errors.NotFound:
                pass

    def test_removed_target_container_stops_with_error(self, docker_test_env):
        test_dir = docker_test_env["test_dir"]
        client = docker.from_env()
        container = client.containers.run(
            "python:3.9-slim",
            ["python3", "-c", "import time; time.sleep(30)"],
            name=f"secbench-removal-{time.time_ns()}",
            detach=True,
        )
        container_id = container.id
        container_name = container.name
        transition_errors = []

        def remove_container():
            try:
                time.sleep(0.3)
                container.remove(force=True)
            except Exception as error:
                transition_errors.append(error)

        transition = threading.Thread(target=remove_container)
        transition.start()
        started = time.monotonic()
        try:
            benchmark = SecBench(interval=0.05, save_to_file=True, cwd=str(test_dir))
            results = benchmark.benchmark_targets(
                containers=[container],
                duration=5,
                analysis_id="container-removal",
            )
            transition.join(timeout=5)

            assert not transition.is_alive()
            assert transition_errors == []
            assert time.monotonic() - started < 4.5
            assert results["exit_status"] == -1
            assert container_name in results["err_out"]
            assert container_id in results["err_out"]

            event_path = (
                test_dir
                / "results-container-removal"
                / "container_unavailable-container-removal.jsonl"
            )
            events = [
                json.loads(line)
                for line in event_path.read_text(encoding="utf-8").splitlines()
            ]
            assert events[-1]["status"] in {"removing", "removed"}
            assert events[-1]["reason"] in {
                "permanent_container_state",
                "container_removed",
            }
        finally:
            transition.join(timeout=5)
            try:
                container.remove(force=True)
            except docker.errors.NotFound:
                pass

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
