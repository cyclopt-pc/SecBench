# Tests intentionally exercise internal SecBench helpers to verify validation,
# lifecycle, and output handling.
# pylint: disable=protected-access

import csv
import importlib
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import matplotlib
import numpy as np
import psutil
import pytest

# Select the headless backend before pyplot or SecBench imports initialize it.
matplotlib.use('Agg')
import matplotlib.pyplot as plt  # pylint: disable=wrong-import-position

# Keep project imports after backend setup because SecBench also imports pyplot.
from monitoring_gui.consumer import consumer_manager  # pylint: disable=wrong-import-position
from secbench.secbench import SecBench  # pylint: disable=wrong-import-position

class TestInitialization:
    def test_host_only_construction_does_not_connect_to_docker(self, secbench_env, monkeypatch):
        def docker_must_not_be_contacted():
            raise AssertionError("host-only construction contacted Docker")

        monkeypatch.setattr(
            "secbench.utils.docker_manager.docker",
            SimpleNamespace(from_env=docker_must_not_be_contacted),
        )
        bm = SecBench(cwd=str(secbench_env["tmp_path"]), save_to_file=False)

        assert bm.docker_client is None

    def test_docker_mode_reports_clear_error_when_daemon_is_unavailable(
        self, secbench_env, monkeypatch
    ):
        def docker_is_unavailable():
            raise OSError("no Docker socket")

        monkeypatch.setattr(
            "secbench.utils.docker_manager.docker",
            SimpleNamespace(from_env=docker_is_unavailable),
        )
        bm = SecBench(cwd=str(secbench_env["tmp_path"]), save_to_file=False)

        with pytest.raises(RuntimeError, match="reachable Docker Engine"):
            bm._require_docker()

    def test_all_constructor_params(self):
        bm = SecBench(
            interval=0.15,
            cwd="/tmp",
            ishost=True,
            execution_environment='host',
            process_timeout=500,
            process_warning_timeout=100,
            cpu_limit=2,
            mem_limit='4g',
            exclude_non_aggregated=True,
            save_to_file=True,
            streaming_mode=False
        )
        assert bm.interval == 0.15
        assert bm.cwd == "/tmp"
        assert bm.is_docker_exec is False
        assert bm.process_timeout == 500
        assert bm.process_warning_timeout == 100
        assert bm.exclude_non_aggregated is True
        assert bm.save_to_file is True
        assert bm.streaming_mode is False

    def test_default_values(self):
        bm = SecBench()
        assert bm.interval == 0.1
        assert bm.cwd == '.'
        assert bm.is_docker_exec is False
        assert bm.process_timeout == 3600
        assert bm.process_warning_timeout == 1200
        assert bm.exclude_non_aggregated is False
        assert bm.save_to_file is True
        assert bm.streaming_mode is False
        assert isinstance(bm.gpu_available, bool)

    def test_amqp_queue_name_uses_analysis_id(self, secbench_env):
        bm = SecBench(cwd=str(secbench_env["tmp_path"]))
        bm._configure_analysis("experiment-42")

        assert bm._amqp_queue_name() == "secbench-experiment-42"

    def test_amqp_queue_name_rejects_more_than_255_bytes(self, secbench_env):
        bm = SecBench(cwd=str(secbench_env["tmp_path"]))
        bm._configure_analysis("a" * 247)

        with pytest.raises(ValueError, match="255-byte limit"):
            bm._amqp_queue_name()

    def test_amqp_queue_expiration_defaults_to_50_minutes(
        self, secbench_env, monkeypatch
    ):
        monkeypatch.delenv("QUEUE_EXPIRATION_MINUTES", raising=False)
        bm = SecBench(cwd=str(secbench_env["tmp_path"]))

        assert bm._amqp_queue_arguments() == {
            "x-expires": 3_000_000,
            "x-queue-type": "classic",
        }

    def test_amqp_queue_expiration_is_configurable(
        self, secbench_env, monkeypatch
    ):
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", "2.5")
        bm = SecBench(cwd=str(secbench_env["tmp_path"]))

        assert bm._amqp_queue_arguments()["x-expires"] == 150_000

    @pytest.mark.parametrize("value", ["", "zero", "0", "-1", "nan", "inf"])
    def test_amqp_queue_expiration_rejects_invalid_values(
        self, secbench_env, monkeypatch, value
    ):
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", value)
        bm = SecBench(cwd=str(secbench_env["tmp_path"]))

        with pytest.raises(ValueError, match="QUEUE_EXPIRATION_MINUTES"):
            bm._amqp_queue_arguments()


class TestBenchmarkCommand:
    def test_container_sigterm_uses_graceful_cleanup_path(
        self, tmp_path, monkeypatch, capsys
    ):
        secbench_module = importlib.import_module("secbench.secbench")

        class FakeMonitor:
            def __init__(self, *_args, **_kwargs):
                pass

            def start(self):
                pass

            def join(self):
                pass

        class FakeManager:
            @staticmethod
            def dict(values):
                return values

        class FakeProcess:
            pid = 987654

            def __init__(self):
                self.communicate_calls = 0
                self.communicate_timeouts = []

            def communicate(self, timeout=None):
                self.communicate_timeouts.append(timeout)
                self.communicate_calls += 1
                if self.communicate_calls == 1:
                    raise secbench_module._ContainerStopRequested
                return b"partial stdout\n", b"partial stderr\n"

            def poll(self):
                return 0

        fake_process = FakeProcess()
        bm = SecBench(
            cwd=str(tmp_path),
            ishost=False,
            save_to_file=False,
            process_timeout=30,
            process_warning_timeout=30,
        )
        monkeypatch.setattr(secbench_module._MP_CONTEXT, "Manager", FakeManager)
        bm._init_shared_dict()
        monkeypatch.setattr(bm, "_init_shared_dict", lambda: None)
        monkeypatch.setattr(secbench_module._MP_CONTEXT, "Process", FakeMonitor)
        monkeypatch.setattr(
            secbench_module.psutil, "Popen", lambda *args, **kwargs: fake_process
        )
        monkeypatch.setattr(
            bm, "_terminate_process_tree", lambda process: "graceful"
        )

        results = bm.benchmark_command("fake-command")

        assert fake_process.communicate_timeouts == [30, 1]
        assert results["exit_status"] == -1
        assert results["terminated"] is True
        assert results["std_out"] == "partial stdout\n"
        assert results["err_out"] == "partial stderr\n"
        assert "Container-stopped process tree termination: graceful" in (
            capsys.readouterr().out
        )

    def test_cpu_intensive_happy_path(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        results = bm.benchmark_command(f"{sys.executable} {script_path}")
        assert results is not None
        assert results["exit_status"] == 0
        assert results["terminated"] is False
        assert "RESULT:" in results["std_out"]

        stats = bm.get_statistics_basic()
        assert stats["numericals"]["cpu_avg"] >= 0
        assert stats["numericals"]["memory_max_rss_mb"] > 0
        assert stats["numericals"]["execution_time"] > 0

    def test_multiprocessing_child_tree(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "multiprocess_workers.py"

        results = bm.benchmark_command(f"{sys.executable} {script_path}")
        assert results is not None
        assert results["exit_status"] == 0
        assert "WORKER:" in results["std_out"]
        assert "DONE" in results["std_out"]

    def test_timeout_kills_process(self, secbench_env, workloads_dir, capsys):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(
            interval=0.05, save_to_file=False, process_timeout=1,
            process_warning_timeout=1, cwd=str(tmp_path)
        )
        script_path = workloads_dir / "wait_forever.py"

        results = bm.benchmark_command(f"{sys.executable} {script_path}")
        assert results["exit_status"] == -1
        assert results["terminated"] is True
        assert "Timed-out process tree termination: graceful" in capsys.readouterr().out

    def test_timeout_kills_launched_process_tree(self, secbench_env, workloads_dir, capsys):
        tmp_path = secbench_env["tmp_path"]
        pid_file = tmp_path / "process_tree_pids.txt"
        bm = SecBench(
            interval=0.05,
            save_to_file=False,
            process_timeout=1,
            process_warning_timeout=10,
            cwd=str(tmp_path),
        )
        script_path = workloads_dir / "spawn_child_forever.py"

        results = bm.benchmark_command(
            f"{sys.executable} {script_path}",
            env_vars={"SECBENCH_TEST_PID_FILE": str(pid_file)},
        )

        assert results["exit_status"] == -1
        assert results["terminated"] is True
        assert "Timed-out process tree termination: forced" in capsys.readouterr().out
        assert pid_file.is_file()
        tree_pids = [int(value) for value in pid_file.read_text().split(",")]
        assert len(tree_pids) == 3
        for pid in tree_pids:
            try:
                process = psutil.Process(pid)
                assert not process.is_running() or process.status() == psutil.STATUS_ZOMBIE
            except psutil.NoSuchProcess:
                pass

    def test_nonexistent_command(self, secbench_env):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=True, cwd=str(tmp_path))

        with pytest.raises(FileNotFoundError):
            bm.benchmark_command(
                "nonexistent_binary_xyz_abc",
                analysis_id="failed-command-launch",
            )

        metadata_path = (
            tmp_path
            / "results-failed-command-launch"
            / "metadata-failed-command-launch.json"
        )
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        assert metadata["exit_status"] == -1
        assert metadata["execution_start"] == -1
        assert metadata["execution_end"] == -1
        assert "nonexistent_binary_xyz_abc" in metadata["err_out"]

    def test_env_vars_passthrough(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "env_echo.py"

        results = bm.benchmark_command(
            f"{sys.executable} {script_path}",
            env_vars={"MY_VAR": "test_hello", "MY_NUM": "42"}
        )
        assert results["exit_status"] == 0
        assert "MY_VAR=test_hello" in results["std_out"]
        assert "MY_NUM=42" in results["std_out"]

    def test_container_workload_does_not_inherit_broker_variables(
        self, secbench_env, monkeypatch
    ):
        monkeypatch.setenv("AMQP_URL", "amqp://user:secret@broker.example/vhost")
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", "42")
        # ishost=False is how SecBench runs inside a Docker/gVisor container.
        bm = SecBench(
            interval=0.05,
            save_to_file=False,
            cwd=str(secbench_env["tmp_path"]),
            ishost=False,
        )
        script = (
            "import os; "
            "print('AMQP_URL=' + os.environ.get('AMQP_URL', 'MISSING')); "
            "print('QUEUE=' + os.environ.get('QUEUE_EXPIRATION_MINUTES', 'MISSING'))"
        )

        results = bm.benchmark_command(f'{sys.executable} -c "{script}"')

        assert results["exit_status"] == 0
        assert "AMQP_URL=MISSING" in results["std_out"]
        assert "QUEUE=MISSING" in results["std_out"]
        # SecBench itself keeps the values so its own streaming still works.
        assert os.environ["AMQP_URL"] == "amqp://user:secret@broker.example/vhost"


class TestBenchmarkScript:
    def test_python_happy_path(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"
        req_path = workloads_dir / "requirements.txt"

        results = bm.benchmark_script("python", str(script_path), str(req_path))
        assert results is not None
        assert results["exit_status"] == 0
        assert "RESULT:" in results["std_out"]

    def test_python_wrong_script_path(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        req_path = workloads_dir / "requirements.txt"

        results = bm.benchmark_script("python", "nonexistent_script.py", str(req_path))
        assert results["exit_status"] != 0

    def test_python_wrong_requirements(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=True, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        results = bm.benchmark_script(
            "python",
            str(script_path),
            "nonexistent_reqs.txt",
            analysis_id="failed-script-setup",
        )
        assert results["exit_status"] != 0
        metadata_path = (
            tmp_path
            / "results-failed-script-setup"
            / "metadata-failed-script-setup.json"
        )
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        assert metadata["exit_status"] == -1
        assert metadata["execution_start"] == -1
        assert metadata["execution_end"] == -1
        assert "nonexistent_reqs.txt" in metadata["err_out"]

    @pytest.mark.parametrize(
        "folder, main_script",
        [("workload", "main.py"), ("workload", "src/main.py"), ("my workload", "main.py")],
    )
    def test_python_script_paths_are_relative_to_cwd(
        self, tmp_path, workloads_dir, monkeypatch, folder, main_script
    ):
        workload = tmp_path / folder
        script = workload / main_script
        script.parent.mkdir(parents=True)
        script.write_text("import os\nprint(f'CWD={os.getcwd()}')\n", encoding="utf-8")
        shutil.copy(workloads_dir / "requirements.txt", workload / "requirements.txt")
        # Python runs from an unrelated folder, as when SecBench is called elsewhere.
        terminal = tmp_path / "terminal"
        terminal.mkdir()
        monkeypatch.chdir(terminal)

        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(workload))
        results = bm.benchmark_script("python", main_script, "requirements.txt")

        assert results["exit_status"] == 0
        assert f"CWD={workload.resolve()}" in results["std_out"]
        assert not list(workload.rglob("venv_*"))
        assert not list(terminal.iterdir())

    def test_resolve_workload_path_uses_cwd(self, tmp_path):
        bm = SecBench(cwd=str(tmp_path))

        assert bm._resolve_workload_path("src/main.py") == str(tmp_path / "src" / "main.py")
        assert bm._resolve_workload_path("/opt/app/main.py") == "/opt/app/main.py"
        assert bm._resolve_workload_path(None) is None

    @staticmethod
    def _node_project(root):
        """A Node project with package.json at the root and the script in src/."""
        (root / "src").mkdir(parents=True)
        (root / "mylib").mkdir()
        # A local file: dependency installs without network access.
        (root / "package.json").write_text(
            '{"name": "app", "version": "1.0.0", '
            '"dependencies": {"mylib": "file:./mylib"}}',
            encoding="utf-8",
        )
        (root / "mylib" / "package.json").write_text(
            '{"name": "mylib", "version": "1.0.0", "main": "index.js"}', encoding="utf-8"
        )
        (root / "mylib" / "index.js").write_text(
            "module.exports = () => 'from mylib';\n", encoding="utf-8"
        )
        (root / "src" / "index.js").write_text(
            "console.log(require('mylib')());\n", encoding="utf-8"
        )

    @pytest.mark.skipif(shutil.which("npm") is None, reason="Node.js/npm is not installed")
    @pytest.mark.parametrize("folder", ["app", "my app"])
    def test_node_uses_package_json_folder_for_scripts_in_subfolders(
        self, tmp_path, monkeypatch, folder
    ):
        monkeypatch.setenv("NPM_CONFIG_AUDIT", "false")
        monkeypatch.setenv("NPM_CONFIG_FUND", "false")
        project = tmp_path / folder
        self._node_project(project)

        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(project))
        results = bm.benchmark_script("node.js", "src/index.js", "package.json")

        assert results["exit_status"] == 0, results["err_out"]
        assert "from mylib" in results["std_out"]
        # SecBench created node_modules, so it removes it again.
        assert not (project / "node_modules").exists()

    @pytest.mark.skipif(shutil.which("npm") is None, reason="Node.js/npm is not installed")
    def test_node_keeps_existing_node_modules(self, tmp_path, monkeypatch):
        monkeypatch.setenv("NPM_CONFIG_AUDIT", "false")
        monkeypatch.setenv("NPM_CONFIG_FUND", "false")
        project = tmp_path / "app"
        self._node_project(project)
        (project / "node_modules").mkdir()

        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(project))
        results = bm.benchmark_script("node.js", "src/index.js", "package.json")

        assert results["exit_status"] == 0, results["err_out"]
        assert (project / "node_modules").is_dir()

    def test_node_rejects_script_outside_package_json_folder(self, tmp_path):
        project = tmp_path / "app"
        (project / "deps").mkdir(parents=True)
        (project / "src").mkdir()
        (project / "deps" / "package.json").write_text('{"name": "app"}', encoding="utf-8")
        (project / "src" / "index.js").write_text("console.log(1);\n", encoding="utf-8")

        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(project))
        results = bm.benchmark_script("node.js", "src/index.js", "deps/package.json")

        assert results["exit_status"] == -1
        assert "must be inside the folder of package.json" in results["err_out"]
        assert not (project / "deps" / "node_modules").exists()

    def test_r_uses_renv_lock_folder_and_quotes_paths(self, tmp_path, monkeypatch):
        project = tmp_path / "my r app"
        (project / "src").mkdir(parents=True)
        (project / "renv.lock").write_text("{}", encoding="utf-8")
        (project / "src" / "main.R").write_text("cat('hi')\n", encoding="utf-8")
        rscript_calls = []
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda args, **kwargs: rscript_calls.append((args, kwargs["cwd"]))
            or SimpleNamespace(returncode=0, stderr=""),
        )

        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(project))
        captured = {}

        def fake_benchmark_command(command, env_vars, analysis_id=None):
            del env_vars, analysis_id
            captured["argv"] = shlex.split(command)
            captured["wrapper"] = Path(captured["argv"][1]).read_text(encoding="utf-8")
            return {"exit_status": 0}

        monkeypatch.setattr(bm, "benchmark_command", fake_benchmark_command)
        results = bm.benchmark_script("r", "src/main.R", "renv.lock")

        assert results["exit_status"] == 0
        # renv commands run in the folder of renv.lock, not next to the script.
        assert {cwd for _args, cwd in rscript_calls} == {str(project)}
        argv = captured["argv"]
        assert argv[0] == "Rscript"
        assert Path(argv[1]).parent == project
        assert f'renv::load("{project}")' in captured["wrapper"]
        assert f'source("{project / "src" / "main.R"}")' in captured["wrapper"]
        # The wrapper is removed after the run, even with spaces in its path.
        assert not Path(argv[1]).exists()


class TestVenvInstaller:
    def test_venv_is_created_next_to_absolute_script(self, tmp_path, monkeypatch):
        venv_module = importlib.import_module("secbench.utils.venv_installer")
        app = tmp_path / "app"
        app.mkdir()
        (app / "main.py").write_text("print('ok')\n", encoding="utf-8")
        (app / "requirements.txt").write_text("", encoding="utf-8")
        terminal = tmp_path / "terminal"
        terminal.mkdir()
        monkeypatch.chdir(terminal)
        created = []
        monkeypatch.setattr(
            venv_module.venv, "create", lambda path, **kwargs: created.append(path)
        )
        monkeypatch.setattr(
            venv_module.subprocess,
            "run",
            lambda *args, **kwargs: SimpleNamespace(returncode=0, stderr=""),
        )

        installer = venv_module.VenvInstaller()
        success, _command = installer.create_venv(
            str(app / "main.py"), str(app / "requirements.txt")
        )

        assert success is True
        assert installer.venv_dir == str(app / "venv_main")
        assert created == [installer.venv_dir]
        # The old path logic created <terminal>/home/... for absolute scripts.
        assert not list(terminal.iterdir())


class TestBenchmarkTargets:
    def test_requires_at_least_one_target(self, secbench_env):
        bm = SecBench(
            interval=0.05,
            save_to_file=False,
            cwd=str(secbench_env["tmp_path"]),
        )

        with pytest.raises(
            ValueError, match="At least one PID or container must be provided"
        ):
            bm.benchmark_targets()

    def test_pid_wait_stops_when_container_collector_reports_failure(self, secbench_env):
        bm = SecBench(
            interval=0.05,
            save_to_file=False,
            cwd=str(secbench_env["tmp_path"]),
        )
        bm.shared_process_dict = {"exit_status": -1}

        assert bm._wait_for_pid_exit([os.getpid()]) is False

    def test_pid_target_monitoring_ctrl_c_flushes_cleanly(self, secbench_env, monkeypatch):
        """Ctrl+C must stop PID and combined-target sessions just like container-only sessions."""
        bm = SecBench(
            interval=0.05,
            save_to_file=False,
            cwd=str(secbench_env["tmp_path"]),
        )
        monitors = []

        class FakeMonitor:
            def __init__(self, *_args, **_kwargs):
                self.started = False
                self.joined = False
                monitors.append(self)

            def start(self):
                self.started = True

            def join(self):
                self.joined = True

        def interrupting_wait(*_args, **_kwargs):
            raise KeyboardInterrupt()

        def local_shared_dict():
            bm.shared_process_dict = bm._init_metrics()
            bm.shared_process_dict.update({
                "target_process_pid": -1,
                "execution_start": -1,
                "execution_end": -1,
                "exit_status": None,
                "std_out": None,
                "err_out": None,
                "terminated": False,
                "skip_benchmarking": False,
            })

        secbench_module = importlib.import_module("secbench.secbench")
        monkeypatch.setattr(secbench_module._MP_CONTEXT, "Process", FakeMonitor)
        monkeypatch.setattr(bm, "_init_shared_dict", local_shared_dict)
        monkeypatch.setattr(bm, "_wait_for_pid_exit", interrupting_wait)

        results = bm.benchmark_targets(pids=[os.getpid()])

        assert results["exit_status"] == 0
        assert results["terminated"] is False
        assert monitors[0].started is True
        assert monitors[0].joined is True

    def test_attach_to_cpu_intensive_pid(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        # Start command in background
        proc = subprocess.Popen([sys.executable, str(script_path)])
        try:
            results = bm.benchmark_targets(pids=[proc.pid])
            assert results is not None
            assert results["exit_status"] == 0
        finally:
            proc.kill()
            proc.wait()

    def test_invalid_pid_prevents_monitoring(self, secbench_env):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))

        with pytest.raises(ValueError, match="invalid or inaccessible PID"):
            bm.benchmark_targets(pids=[999999])

    def test_one_invalid_pid_prevents_all_monitoring(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        proc = subprocess.Popen([sys.executable, str(script_path)])
        try:
            with pytest.raises(ValueError, match="999999"):
                bm.benchmark_targets(pids=[proc.pid, 999999])
        finally:
            proc.kill()
            proc.wait()

    def test_multiple_valid_pids(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        proc1 = subprocess.Popen([sys.executable, str(script_path)])
        proc2 = subprocess.Popen([sys.executable, str(script_path)])
        try:
            results = bm.benchmark_targets(pids=[proc1.pid, proc2.pid])
            assert results is not None
            assert results["exit_status"] == 0
        finally:
            proc1.kill()
            proc2.kill()
            proc1.wait()
            proc2.wait()

    def test_target_sessions_append_by_default(
        self, secbench_env, workloads_dir
    ):
        tmp_path = secbench_env["tmp_path"]
        script_path = workloads_dir / "cpu_intensive.py"
        analysis_id = "continued-target"

        def run_session():
            benchmark = SecBench(
                interval=0.05,
                save_to_file=True,
                cwd=str(tmp_path),
            )
            process = subprocess.Popen([sys.executable, str(script_path)])
            try:
                benchmark.benchmark_targets(
                    pids=[process.pid],
                    analysis_id=analysis_id,
                )
            finally:
                process.kill()
                process.wait()

        run_session()
        live_path = (
            tmp_path
            / f"results-{analysis_id}"
            / f"live_metrics-{analysis_id}.csv"
        )
        with live_path.open(newline="", encoding="utf-8") as live_file:
            first_rows = list(csv.DictReader(live_file))

        run_session()
        with live_path.open(newline="", encoding="utf-8") as live_file:
            combined_rows = list(csv.DictReader(live_file))

        assert first_rows
        assert len(combined_rows) > len(first_rows)
        assert int(combined_rows[len(first_rows)]["sample_milliseconds"]) >= int(
            first_rows[-1]["sample_milliseconds"]
        )


class TestBenchmarkSystem:
    def test_system_monitoring_ctrl_c(self, secbench_env, monkeypatch):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))

        def mock_sleep(_secs):
            raise KeyboardInterrupt()
        monkeypatch.setattr(time, "sleep", mock_sleep)

        results = bm.benchmark_system()
        assert results is not None
        assert results["execution_start"] > 0

    def test_system_metrics_structure(self, secbench_env, monkeypatch):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))

        def mock_sleep(_secs):
            raise KeyboardInterrupt()
        monkeypatch.setattr(time, "sleep", mock_sleep)

        results = bm.benchmark_system()
        assert "sys_cpu_times" in results
        assert "sys_virtual_memory" in results
        assert "sys_disk_io_counters" in results


CTRL_C_RUNNER = """
import json
import os
import sys

from secbench import SecBench


def main():
    mode, workdir = sys.argv[1], sys.argv[2]
    # The package .env is loaded with override=True at import time, so set the
    # interval afterwards. No periodic save can happen during the test: every
    # sample in the CSV must come from the final save after Ctrl+C.
    os.environ["UPDATE_INTERVAL"] = "60"
    bm = SecBench(interval=0.05, cwd=workdir, save_to_file=True)
    if mode == "system":
        results = bm.benchmark_system(analysis_id="ctrlc")
    else:
        results = bm.benchmark_command(sys.argv[3], analysis_id="ctrlc")
    print("RESULT " + json.dumps({
        "terminated": results.get("terminated"),
        "exit_status": results.get("exit_status"),
    }), flush=True)


# Required where multiprocessing re-imports the main script in new processes
# (forkserver, the Linux default from Python 3.14, and spawn on macOS/Windows).
if __name__ == "__main__":
    main()
"""


def _run_and_press_ctrl_c(tmp_path, mode, command=None, ready_text="Starting"):
    """Start SecBench in its own process group and send Ctrl+C like a terminal.

    A terminal delivers SIGINT to every process in the foreground group, so
    SecBench's collector and the measured command receive it too.
    """
    runner = tmp_path / "ctrl_c_runner.py"
    runner.write_text(CTRL_C_RUNNER, encoding="utf-8")
    log_path = tmp_path / "ctrl_c_output.log"
    env = dict(
        os.environ,
        PYTHONUNBUFFERED="1",
        MPLBACKEND="Agg",
        PYTHONPATH=os.pathsep.join(
            [str(Path(__file__).resolve().parent.parent / "src"),
             os.environ.get("PYTHONPATH", "")]
        ),
    )
    args = [sys.executable, str(runner), mode, str(tmp_path)]
    if command is not None:
        args.append(command)
    with open(log_path, "w", encoding="utf-8") as log:
        process = subprocess.Popen(
            args, stdout=log, stderr=subprocess.STDOUT, env=env,
            start_new_session=True,
        )
    try:
        deadline = time.monotonic() + 60
        while ready_text not in log_path.read_text(encoding="utf-8"):
            assert process.poll() is None, log_path.read_text(encoding="utf-8")
            assert time.monotonic() < deadline, "SecBench did not start"
            time.sleep(0.1)
        time.sleep(2)  # collect some samples before stopping
        stop_ms = time.time() * 1000
        os.killpg(process.pid, signal.SIGINT)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            pytest.fail("SecBench did not exit after one Ctrl+C:\n"
                        + log_path.read_text(encoding="utf-8"))
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
    return log_path.read_text(encoding="utf-8"), stop_ms


def _assert_complete_csv(tmp_path, stop_ms, output):
    csv_path = tmp_path / "results-ctrlc" / "live_metrics-ctrlc.csv"
    assert csv_path.exists(), f"No CSV saved after Ctrl+C:\n{output}"
    with open(csv_path, newline="", encoding="utf-8") as csv_file:
        rows = list(csv.DictReader(csv_file))
    assert rows, output
    # The final save must include the samples up to the moment of Ctrl+C.
    assert float(rows[-1]["sample_milliseconds"]) >= stop_ms - 1500, output
    assert "Traceback" not in output, output


@pytest.mark.skipif(sys.platform == "win32", reason="Needs POSIX process groups")
class TestCtrlC:
    def test_system_monitoring_saves_every_sample(self, tmp_path):
        output, stop_ms = _run_and_press_ctrl_c(
            tmp_path, "system", ready_text="Starting system monitoring")

        _assert_complete_csv(tmp_path, stop_ms, output)

    def test_command_stops_after_one_ctrl_c_and_saves(self, tmp_path):
        output, stop_ms = _run_and_press_ctrl_c(
            tmp_path, "command", "sleep 60", ready_text="Starting target process")

        _assert_complete_csv(tmp_path, stop_ms, output)
        assert "Interrupted (Ctrl+C)" in output
        assert 'RESULT {"terminated": true, "exit_status": -1}' in output
        metadata = json.loads(
            (tmp_path / "results-ctrlc" / "metadata-ctrlc.json").read_text(encoding="utf-8"))
        assert metadata["terminated"] is True
        assert metadata["exit_status"] == -1

    def test_command_that_ignores_ctrl_c_is_stopped_and_saved(self, tmp_path):
        output, stop_ms = _run_and_press_ctrl_c(
            tmp_path, "command", "sh -c 'trap \"\" INT; sleep 60'",
            ready_text="Starting target process")

        _assert_complete_csv(tmp_path, stop_ms, output)
        assert 'RESULT {"terminated": true, "exit_status": -1}' in output


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="fork is used on Linux only")
class TestHelperProcessStartMethod:
    """SecBench starts its own processes with fork on Linux on every Python
    version; Python 3.14 changed the Linux default to forkserver."""

    def test_linux_uses_fork(self):
        secbench_module = importlib.import_module("secbench.secbench")
        assert secbench_module._MP_CONTEXT.get_start_method() == "fork"

    def test_script_without_main_guard_runs(self, tmp_path):
        """Under forkserver, a script without the __main__ guard crashes when
        SecBench starts its Manager process."""
        script = tmp_path / "no_guard.py"
        script.write_text(
            "from secbench import SecBench\n"
            f"bm = SecBench(interval=0.05, cwd={str(tmp_path)!r}, save_to_file=False)\n"
            "results = bm.benchmark_command('sleep 0.5')\n"
            "print('EXIT', results['exit_status'])\n",
            encoding="utf-8",
        )
        env = dict(
            os.environ,
            MPLBACKEND="Agg",
            PYTHONPATH=os.pathsep.join(
                [str(Path(__file__).resolve().parent.parent / "src"),
                 os.environ.get("PYTHONPATH", "")]
            ),
        )
        completed = subprocess.run(
            [sys.executable, str(script)], capture_output=True, text=True,
            env=env, timeout=60, check=False,
        )

        assert completed.returncode == 0, completed.stdout + completed.stderr
        assert "EXIT 0" in completed.stdout

    def test_unpicklable_attribute_does_not_block_collector(self, tmp_path):
        """Under forkserver the SecBench object is pickled to start the
        collector; a Docker client (here a lock) cannot be pickled."""
        bm = SecBench(interval=0.05, cwd=str(tmp_path), save_to_file=False)
        bm.docker_client = threading.Lock()
        target = subprocess.Popen(["sleep", "30"])
        try:
            results = bm.benchmark_targets(pids=[target.pid], duration=1)
        finally:
            target.kill()
            target.wait()

        assert results["sample_milliseconds"]


class TestStatistics:
    def test_statistics_basic_structure(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")
        stats = bm.get_statistics_basic()

        assert "timeseries" in stats
        assert "numericals" in stats
        assert "metadata" in stats

        timeseries = stats["timeseries"]
        assert "timestamps_s" in timeseries
        assert "cpu_percentages_norm" in timeseries
        assert "memory_values_rss_mb" in timeseries
        assert "memory_values_uss_mb" in timeseries

    def test_statistics_basic_values_nonzero(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")
        stats = bm.get_statistics_basic()

        numericals = stats["numericals"]
        assert numericals["execution_time"] > 0
        assert numericals["memory_max_rss_mb"] > 10 # Since we allocated 50MB
        assert numericals["cpu_avg"] >= 0

    def test_statistics_basic_with_raw(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")
        stats = bm.get_statistics_basic(with_raw=True)
        assert "raw" in stats

    def test_statistics_full_structure(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")
        stats = bm.get_statistics_full()

        assert "timeseries" in stats
        assert "numericals" in stats
        assert "metadata" in stats

        ts = stats["timeseries"]
        assert "cpu_percentages_moving_avg" in ts
        assert "memory_values_rss_mb_moving_avg" in ts
        assert "memory_values_uss_mb_moving_avg" in ts
        assert "total_read_mb_moving_avg" in ts
        assert "total_write_mb_moving_avg" in ts

    def test_get_raw_results_keys(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")
        raw = bm.get_raw_results()

        assert isinstance(raw["sample_milliseconds"], list)
        assert isinstance(raw["cpu_percentages"], list)
        assert isinstance(raw["memory_values"], list)
        assert isinstance(raw["io_values"], list)
        assert "sys_cpu_times" in raw
        assert "sys_virtual_memory" in raw

    def test_get_metadata_keys(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")
        meta = bm.get_metadata()

        expected_keys = {"target_process_pid", "execution_start", "execution_end", "exit_status",
                         "std_out", "err_out", "terminated", "skip_benchmarking"}
        assert set(meta.keys()) == expected_keys


class TestPlotStatistics:
    def test_plot_creates_figures(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}")

        plt.close('all')
        before = len(plt.get_fignums())
        bm.plot_statistics()
        after = len(plt.get_fignums())
        assert after > before


class TestCSVExport:
    @pytest.mark.parametrize("analysis_id", ["bad id", "../escape", "-leading"])
    def test_invalid_analysis_id_is_rejected(self, tmp_path, analysis_id):
        bm = SecBench(save_to_file=True, cwd=str(tmp_path))

        with pytest.raises(ValueError, match="analysis_id"):
            bm._configure_analysis(analysis_id)

    def test_generated_analysis_ids_create_distinct_id_qualified_paths(self, tmp_path):
        first = SecBench(save_to_file=True, cwd=str(tmp_path))
        second = SecBench(save_to_file=True, cwd=str(tmp_path))
        first._configure_analysis()
        second._configure_analysis()

        assert first.analysis_id != second.analysis_id
        assert first.results_folder_path != second.results_folder_path
        assert first.results_folder_path.endswith(f"results-{first.analysis_id}")

    def test_existing_analysis_output_is_rejected(self, tmp_path):
        bm = SecBench(save_to_file=True, cwd=str(tmp_path))
        bm._configure_analysis("existing-run")
        os.makedirs(bm.results_folder_path)
        csv_path = os.path.join(
            bm.results_folder_path,
            "live_metrics-existing-run.csv",
        )
        with open(csv_path, "w", encoding="utf-8") as csv_file:
            csv_file.write("sample_milliseconds\n")

        with pytest.raises(FileExistsError, match="existing-run"):
            bm._require_new_analysis_output()

    def test_existing_container_unavailable_log_is_rejected(self, tmp_path):
        bm = SecBench(save_to_file=True, cwd=str(tmp_path))
        bm._configure_analysis("existing-events")
        os.makedirs(bm.results_folder_path)
        event_path = os.path.join(
            bm.results_folder_path,
            "container_unavailable-existing-events.jsonl",
        )
        with open(event_path, "w", encoding="utf-8") as event_file:
            event_file.write("{}\n")

        with pytest.raises(FileExistsError, match="existing-events"):
            bm._require_new_analysis_output()

    def test_csv_created_with_headers(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=True, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}", analysis_id="csv_headers")
        csv_file = tmp_path / "results-csv_headers" / "live_metrics-csv_headers.csv"

        assert csv_file.exists()
        with open(csv_file, "r") as f:
            reader = csv.reader(f)
            headers = next(reader)
            assert "analysis_id" not in headers
            assert "sample_milliseconds" in headers
            assert "cpu_percentages" in headers

    def test_csv_has_data_rows(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=True, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(f"{sys.executable} {script_path}", analysis_id="csv_rows")
        csv_file = tmp_path / "results-csv_rows" / "live_metrics-csv_rows.csv"

        with open(csv_file, "r") as f:
            reader = csv.reader(f)
            headers = next(reader)
            first_data_row = next(reader)
            assert len(first_data_row) == len(headers)
            assert int(first_data_row[headers.index("sample_milliseconds")]) > 0

    def test_command_writes_execution_metadata_without_changing_csv(
        self, secbench_env, workloads_dir
    ):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=True, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        bm.benchmark_command(
            f"{sys.executable} {script_path}",
            analysis_id="command-metadata",
        )

        results_dir = tmp_path / "results-command-metadata"
        metadata_path = results_dir / "metadata-command-metadata.json"
        csv_path = results_dir / "live_metrics-command-metadata.csv"

        with metadata_path.open("r", encoding="utf-8") as metadata_file:
            metadata = json.load(metadata_file)
        with csv_path.open("r", encoding="utf-8", newline="") as csv_file:
            headers = next(csv.reader(csv_file))

        assert metadata["exit_status"] == 0
        assert metadata["terminated"] is False
        assert metadata["execution_end"] >= metadata["execution_start"]
        assert "analysis_id" not in headers


class TestCSVReload:
    def test_fresh_instance_requires_analysis_id(self, tmp_path):
        bm = SecBench(save_to_file=True, cwd=str(tmp_path))

        with pytest.raises(ValueError, match="analysis_id is required"):
            bm.load_metrics_from_csv()

    def test_csv_round_trip(self, secbench_env, workloads_dir):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=True, cwd=str(tmp_path))
        script_path = workloads_dir / "cpu_intensive.py"

        # Execute, exporting CSV
        bm.benchmark_command(f"{sys.executable} {script_path}", analysis_id="csv_round_trip")
        bm.load_metrics_from_csv()
        stats_orig = bm.get_statistics_basic()

        # Create a fresh benchmarker and reload metrics from CSV
        bm2 = SecBench(interval=0.05, cwd=str(tmp_path))
        # Set dummy metadata values so reload doesn't crash on statistics computation
        bm2._init_shared_dict()
        bm2.shared_process_dict["execution_start"] = bm.shared_process_dict["execution_start"]
        bm2.shared_process_dict["execution_end"] = bm.shared_process_dict["execution_end"]
        bm2.shared_process_dict["exit_status"] = bm.shared_process_dict["exit_status"]
        bm2.shared_process_dict["std_out"] = bm.shared_process_dict["std_out"]
        bm2.shared_process_dict["err_out"] = bm.shared_process_dict["err_out"]
        bm2.shared_process_dict["terminated"] = bm.shared_process_dict["terminated"]
        bm2.shared_process_dict["skip_benchmarking"] = bm.shared_process_dict["skip_benchmarking"]

        bm2.load_metrics_from_csv(analysis_id="csv_round_trip")
        stats_reloaded = bm2.get_statistics_basic()

        assert (
            stats_reloaded["numericals"]["execution_time"]
            == stats_orig["numericals"]["execution_time"]
        )
        assert (
            stats_reloaded["numericals"]["memory_max_rss_mb"]
            == stats_orig["numericals"]["memory_max_rss_mb"]
        )
        assert np.isclose(
            stats_reloaded["numericals"]["cpu_avg"],
            stats_orig["numericals"]["cpu_avg"], atol=1.0
        )


class TestLoadDockerResults:
    def test_load_docker_results_success(self, secbench_env):
        tmp_path = secbench_env["tmp_path"]
        analysis_id = "test_analysis_123"
        results_dir = tmp_path / "results_docker"
        results_dir.mkdir(parents=True, exist_ok=True)

        stats_data = {"numericals": {"cpu_avg": 42.0}}
        meta_data = {"exit_status": 0}

        with open(results_dir / f"statistics-{analysis_id}.json", "w") as f:
            json.dump(stats_data, f)
        with open(results_dir / f"metadata-{analysis_id}.json", "w") as f:
            json.dump(meta_data, f)

        bm = SecBench()
        success, stats, meta = bm.load_docker_results(str(results_dir), analysis_id)
        assert success is True
        assert stats["numericals"]["cpu_avg"] == 42.0
        assert meta["exit_status"] == 0

    def test_load_docker_results_missing(self):
        bm = SecBench()
        success, stats, meta = bm.load_docker_results("/nonexistent/folder", "invalid_id")
        assert success is False
        assert stats == {}
        assert meta == {}


class TestAMQPConnectionFailure:
    def test_amqp_bogus_url_no_crash(self, secbench_env):
        tmp_path = secbench_env["tmp_path"]
        bm = SecBench(interval=0.05, save_to_file=False, streaming_mode=True, cwd=str(tmp_path))
        bm.amqp_url = "amqp://bogus_guest:bogus_pass@localhost:9999/%2F"
        bm.queue_name = "test_bogus_queue"

        # Verify that it doesn't crash but exits or continues gracefully
        results = bm.benchmark_command("echo hello_bogus")
        assert results is not None
        assert results["exit_status"] == 0


class TestConsumerManager:
    def test_parse_queues_string(self):
        res = consumer_manager.parse_queues("q1,q2:4,q3")
        assert res == {"q1": 1, "q2": 4, "q3": 1}

    def test_parse_queues_dict(self):
        res = consumer_manager.parse_queues({"queue_a": 2, "queue_b": "invalid_cpu"})
        assert res == {"queue_a": 2, "queue_b": 1}

    def test_parse_queues_list(self):
        res = consumer_manager.parse_queues(["q1:2", "q2"])
        assert res == {"q1": 2, "q2": 1}

    def test_manager_status_stopped(self):
        status = consumer_manager.get_status()
        assert status["overall_status"] == "STOPPED"
