# pylint: disable=no-name-in-module, import-error, line-too-long, too-many-lines
"""
Performance Benchmarking Engine

This module provides comprehensive performance monitoring for CPU, memory, I/O operations,
and process statistics during execution. Supports host and Docker(-gVisor) execution.

Data Collection includes CPU (Percentage, time breakdowns (user/system/iowait), process
affinity), Memory (RSS, USS, VMS, shared memory, swap usage, and detailed memory mapping),
I/O (Read/write operations), Process (Thread count, file descriptors, context switches,
priority levels), System (Process tree hierarchy, user/group IDs, creation timestamps).

Output Formats: Raw data, Statistics, Metadata, Visualizations
"""

from collections import deque
import multiprocessing
import shutil
import tempfile
import threading
import sys
import os
import subprocess
import shlex
import time
import math
import json
import csv
import re
import signal
import uuid
import pika

try:
    import pynvml
    _pynvml_available = True
except ImportError:
    _pynvml_available = False

import numpy as np
import psutil
import matplotlib.pyplot as plt
from dotenv import load_dotenv

if __name__ == "__main__":
    from utils.utils import current_milli_time, moving_average, call_attr_safe, add_dict_values, remove_dict_keys, ionice_to_dict, get_dict_safe
    from utils.timeout_handler import TimeoutHandler
    from utils.venv_installer import VenvInstaller
    from utils.docker_manager import DockerManager, CgroupTelemetryError
    from utils.system_metrics import sample_host_metrics
else:
    from .utils.utils import current_milli_time, moving_average, call_attr_safe, add_dict_values, remove_dict_keys, ionice_to_dict, get_dict_safe
    from .utils.timeout_handler import TimeoutHandler
    from .utils.venv_installer import VenvInstaller
    from .utils.docker_manager import DockerManager, CgroupTelemetryError
    from .utils.system_metrics import sample_host_metrics

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '.env'), override=True)

# SecBench's own files, copied into every Docker/gVisor build context.
PACKAGE_DIR = os.path.dirname(os.path.abspath(__file__))

# How SecBench starts its own helper processes (collector and Manager).
# On Linux, always "fork": Python's default up to 3.13. From 3.14 Linux defaults
# to "forkserver", which re-runs the user's main script and must pickle the
# SecBench object; a Docker client cannot be pickled. macOS and Windows keep
# Python's default ("spawn"): fork is unsafe on macOS and absent on Windows.
# The module itself is used there so the user's set_start_method() still works.
if sys.platform.startswith("linux"):
    _MP_CONTEXT = multiprocessing.get_context("fork")
else:
    _MP_CONTEXT = multiprocessing


class _ContainerStopRequested(Exception):
    """Interrupt a container workload so SecBench can flush its outputs."""


def _raise_container_stop_requested(_signum, _frame):
    """Convert Docker's SIGTERM into SecBench's graceful termination path."""
    raise _ContainerStopRequested


class SecBench(DockerManager):
    """
    Performance benchmarking engine for monitoring source code or shell commands execution.

    Provides comprehensive resource monitoring (CPU, memory, I/O) for scripts
    running in host or containerized environments. Supports real-time metrics collection,
    statistical analysis, and timeout handling.
    """
    AMQP_QUEUE_PREFIX = "secbench-"
    DEFAULT_QUEUE_EXPIRATION_MINUTES = 50.0
    MAX_AMQP_QUEUE_NAME_BYTES = 255
    CONTAINER_TIMEOUT_GRACE_SECONDS = 60
    TARGET_CONTAINER_METRIC_FIELDS = (
        "cpu_percent",
        "user_seconds",
        "system_seconds",
        "memory_current",
        "memory_anon",
        "memory_file",
        "memory_swap",
        "memory_active_anon",
        "memory_inactive_anon",
        "memory_active_file",
        "memory_inactive_file",
        "memory_pgfault",
        "memory_pgmajfault",
        "io_read_bytes",
        "io_write_bytes",
        "io_read_operations",
        "io_write_operations",
        "tasks_current",
        "network_rx_bytes",
        "network_tx_bytes",
        "network_rx_packets",
        "network_tx_packets",
        "network_rx_dropped",
        "network_tx_dropped",
        "network_rx_errors",
        "network_tx_errors",
    )

    def __init__(self, interval=0.1, cwd='.', ishost=True, execution_environment='host',
                 process_timeout=3600, process_warning_timeout=1200,
                 cpu_limit=4, mem_limit='8g', exclude_non_aggregated=False,
                 save_to_file=True, streaming_mode=False) -> None:
        self.execution_environment = execution_environment
        self.interval = interval
        self.shared_process_dict = {}
        self.cwd = cwd
        self.process_timeout = process_timeout
        self.process_warning_timeout = process_warning_timeout
        self.exclude_non_aggregated = exclude_non_aggregated
        self.save_to_file = save_to_file
        self.live = False
        self.update_interval = None
        self.streaming_mode = streaming_mode
        self.amqp_url = None
        self.queue_name = None
        self.results_folder_path = None
        self.is_docker_exec = (execution_environment in ('docker', 'docker-gvisor')) or (not ishost)

        # Detect GPU availability once at construction time
        self.gpu_available = False
        if _pynvml_available:
            try:
                pynvml.nvmlInit()
                self.gpu_available = pynvml.nvmlDeviceGetCount() > 0
                pynvml.nvmlShutdown()
            except pynvml.NVMLError:
                pass

        # Store Docker configuration without connecting to the daemon.  Host-only
        # modes must work on systems where Docker is not installed or running.
        super().__init__(execution_environment, cpu_limit, mem_limit)

    def _configure_analysis(self, analysis_id=None):
        """Select a filesystem- and Docker-safe identifier for one benchmark run."""
        if analysis_id is None:
            analysis_id = f"run-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}"
        analysis_id = str(analysis_id)
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", analysis_id):
            raise ValueError(
                "analysis_id must start with a letter or number and contain only "
                "letters, numbers, '.', '_' or '-'."
            )
        self.analysis_id = analysis_id
        self.results_folder_path = os.path.join(self.cwd, f"results-{analysis_id}")
        return analysis_id

    def _require_new_analysis_output(self, include_container=False):
        """Refuse an ID whose output files already belong to an earlier run."""
        if not self.save_to_file:
            return
        filenames = [
            f"live_metrics-{self.analysis_id}.csv",
            f"statistics-{self.analysis_id}.json",
            f"metadata-{self.analysis_id}.json",
        ]
        if include_container:
            filenames.append(f"container_metrics-{self.analysis_id}.csv")
        filenames.append(f"container_unavailable-{self.analysis_id}.jsonl")
        existing = [
            os.path.join(self.results_folder_path, filename)
            for filename in filenames
            if os.path.exists(os.path.join(self.results_folder_path, filename))
        ]
        if existing:
            raise FileExistsError(
                f"analysis_id '{self.analysis_id}' already has output; "
                "choose another analysis_id. Existing file(s): "
                + ", ".join(existing)
            )

    def _docker_workspace(self):
        """Return the workspace folder name used inside the container."""
        if not os.path.isdir(self.cwd):
            raise ValueError("cwd must be an existing directory for container execution")
        # Matches the results mount target computed in run_docker_container.
        name = os.path.basename(os.path.normpath(os.path.abspath(self.cwd)))
        # SecBench's files share /workspace with the workload folder.
        if name in {"secbench", *os.listdir(PACKAGE_DIR)}:
            raise ValueError(
                f"cwd folder name '{name}' clashes with SecBench files inside "
                "the container; rename the folder"
            )
        return name

    def _resolve_workload_path(self, path):
        """Resolve a script input against cwd; absolute paths stay unchanged."""
        if path is None:
            return None
        return os.path.abspath(os.path.join(self.cwd, os.fspath(path)))

    def _workspace_relative_path(self, path, label):
        """Return a container script input relative to cwd, rejecting outside paths."""
        workspace = os.path.realpath(self.cwd)
        full_path = os.path.realpath(os.path.join(workspace, os.fspath(path)))
        try:
            inside_workspace = os.path.commonpath([workspace, full_path]) == workspace
        except ValueError:
            inside_workspace = False
        if not inside_workspace or full_path == workspace:
            raise ValueError(f"{label} must be inside cwd for container execution")
        return os.path.relpath(full_path, workspace).replace(os.sep, "/")

    def _create_docker_build_context(self, execution_folder_name):
        """Copy SecBench and the workload into a temporary Docker build context."""
        workspace = os.path.realpath(self.cwd)

        def ignore_previous_run_outputs(directory, names):
            if os.path.realpath(directory) != workspace:
                return set()
            return {name for name in names if name.startswith(("results-", "Dockerfile-"))}

        context_path = tempfile.mkdtemp(prefix="secbench-build-")
        try:
            # The local .env holds broker credentials; containers receive the
            # needed values as runtime environment variables instead.
            shutil.copytree(
                PACKAGE_DIR,
                os.path.join(context_path, "secbench"),
                ignore=shutil.ignore_patterns(".env", "__pycache__", "*.pyc"),
            )
            shutil.copytree(
                workspace,
                os.path.join(context_path, execution_folder_name),
                symlinks=True,
                ignore=ignore_previous_run_outputs,
            )
        except BaseException:
            shutil.rmtree(context_path, ignore_errors=True)
            raise
        return context_path

    def _validate_setup_script(self, setup_script):
        """Validate and normalize an optional setup file inside the workspace."""
        if setup_script is None:
            return None
        setup_script = os.fspath(setup_script)
        if os.path.isabs(setup_script):
            raise ValueError("setup_script must be relative to cwd")

        workspace = os.path.realpath(self.cwd)
        setup_path = os.path.realpath(os.path.join(workspace, setup_script))
        try:
            inside_workspace = os.path.commonpath([workspace, setup_path]) == workspace
        except ValueError:
            inside_workspace = False
        if not inside_workspace:
            raise ValueError("setup_script must be inside cwd")
        if not os.path.isfile(setup_path):
            raise ValueError(f"setup_script does not exist or is not a file: {setup_script}")

        relative_path = os.path.relpath(setup_path, workspace)
        if not re.fullmatch(r"[A-Za-z0-9_./ -]+", relative_path):
            raise ValueError(
                "setup_script contains unsupported path characters"
            )
        return relative_path.replace(os.sep, "/")

    def _docker_runtime_environment(self, env_vars, benchmark_mode, command=None):
        """Combine workload variables with SecBench-controlled runtime values."""
        runtime_env = dict(env_vars or {})
        runtime_env['SAVE_TO_FILE'] = '1' if self.save_to_file else '0'
        runtime_env['STREAMING_MODE'] = '1' if self.streaming_mode else '0'
        runtime_env['BENCHMARK_MODE'] = benchmark_mode
        runtime_env['UPDATE_INTERVAL'] = os.environ.get('UPDATE_INTERVAL', '5')
        if command is not None:
            runtime_env['BENCHMARK_COMMAND'] = command
        if self.streaming_mode:
            amqp_url = os.environ.get('AMQP_URL', '')
            if amqp_url:
                self._amqp_queue_name()
                self._amqp_queue_arguments()
                runtime_env['AMQP_URL'] = amqp_url
                runtime_env['QUEUE_EXPIRATION_MINUTES'] = os.environ.get(
                    'QUEUE_EXPIRATION_MINUTES',
                    str(self.DEFAULT_QUEUE_EXPIRATION_MINUTES),
                )
        return runtime_env

    def _amqp_queue_name(self):
        """Return the run-qualified RabbitMQ queue name."""
        if self.analysis_id is None:
            raise ValueError("analysis_id must be configured before AMQP streaming")
        queue_name = f"{self.AMQP_QUEUE_PREFIX}{self.analysis_id}"
        if len(queue_name.encode("utf-8")) > self.MAX_AMQP_QUEUE_NAME_BYTES:
            raise ValueError(
                "The AMQP queue name exceeds RabbitMQ's 255-byte limit; "
                "use an analysis_id of at most 246 ASCII characters."
            )
        return queue_name

    def _amqp_queue_arguments(self):
        """Build RabbitMQ queue arguments from the streaming environment."""
        raw_minutes = os.environ.get(
            'QUEUE_EXPIRATION_MINUTES',
            str(self.DEFAULT_QUEUE_EXPIRATION_MINUTES),
        )
        try:
            expiration_minutes = float(raw_minutes)
        except (TypeError, ValueError) as error:
            raise ValueError(
                "QUEUE_EXPIRATION_MINUTES must be a positive number"
            ) from error
        if not math.isfinite(expiration_minutes) or expiration_minutes <= 0:
            raise ValueError(
                "QUEUE_EXPIRATION_MINUTES must be a positive number"
            )
        expiration_ms = int(expiration_minutes * 60 * 1000)
        if expiration_ms <= 0:
            raise ValueError(
                "QUEUE_EXPIRATION_MINUTES is too small; it must convert to at "
                "least one millisecond"
            )
        return {
            'x-expires': expiration_ms,
            'x-queue-type': 'classic',
        }

    def _run_docker_benchmark(self, analysis_id, dockerfile_path,
                              results_folder_path, env_vars, context_path):
        """Build, run, and clean up a prepared script or command benchmark image."""
        try:
            client = self._require_docker()
            # The outer container collector flushes on the same interval as the host modes.
            self.update_interval = int(os.getenv('UPDATE_INTERVAL', '5'))
            # Keep the Dockerfile with the results; the build folder is temporary.
            os.makedirs(results_folder_path, exist_ok=True)
            kept_dockerfile_path = os.path.join(
                results_folder_path, os.path.basename(dockerfile_path)
            )
            shutil.copyfile(dockerfile_path, kept_dockerfile_path)
            image = self.build_docker_image(analysis_id, dockerfile_path, context_path)
        finally:
            shutil.rmtree(context_path, ignore_errors=True)
        dockerfile_path = kept_dockerfile_path
        run_success, container, container_logs, container_metrics = (
            False, None, None, None
        )
        try:
            run_success, container, container_logs, container_metrics = (
                self.run_docker_container(
                    image,
                    results_folder_path,
                    analysis_id,
                    self.process_timeout + self.CONTAINER_TIMEOUT_GRACE_SECONDS,
                    env_vars,
                )
            )
        except Exception as exc:  # pylint: disable=broad-except
            print(f"Docker container operation failed: {str(exc)}")
        finally:
            try:
                if container is not None:
                    self.remove_docker_container(container)
                else:
                    container_name = f"secbench-{analysis_id}"
                    container_obj = client.containers.get(container_name)
                    self.remove_docker_container(container_obj)
            except Exception:  # pylint: disable=broad-except
                pass
            self.remove_docker_image(image)

        return (
            run_success,
            dockerfile_path,
            results_folder_path,
            container_logs,
            container_metrics,
        )

    def _init_shared_dict(self):
        # TODO: Remove unecessary values
        shared_process_dict_template = {
            "target_process_pid": -1,
            "execution_start": -1,
            "execution_end": -1,
            "sample_milliseconds": deque([]),
            "cpu_percentages": deque([]),
            "memory_values": deque([]),
            "io_values": deque([]),
            "cpu_times": deque([]),
            "ctx_switches": deque([]),
            "num_threads": deque([]),
            "num_fds": deque([]),
            "nice": deque([]),
            "ionice": deque([]),
            "status": deque([]),
            "gids": deque([]),
            "uids": deque([]),
            "ppid": deque([]),
            "name": deque([]),
            "cpu_num": deque([]),
            "create_time": deque([]),
            "terminal": deque([]),
            "username": deque([]),
            # System-wide metrics
            "sys_cpu_times": deque([]),
            "sys_cpu_percent": deque([]),
            "sys_cpu_times_percent": deque([]),
            "sys_cpu_stats": deque([]),
            "sys_cpu_freq": deque([]),
            "sys_virtual_memory": deque([]),
            "sys_swap_memory": deque([]),
            "sys_disk_io_counters": deque([]),
            "sys_net_io_counters": deque([]),
            "cpu_count": None,
            "exit_status": None,
            "std_out": None,
            "err_out": None,
            "terminated": False,
            "skip_benchmarking": False
        }
        if self.gpu_available:
            shared_process_dict_template["sys_gpu"] = deque([])
            shared_process_dict_template["gpu_process"] = deque([])

        manager = _MP_CONTEXT.Manager()
        self.shared_process_dict = manager.dict(shared_process_dict_template)

    def install_R_dependencies(self, main_script, requirements_file):
        """
        Restore the renv project described by ``requirements_file`` and return
        the Rscript command for running the input script.

        Args:
            main_script (str): Main R script path (including the .R extension)
            requirements_file (str): The project's ``renv.lock``; its folder is
              the renv project.
        Returns:
            tuple: (success, command)
        """
        success = True
        script = os.path.join(os.getcwd(), main_script)
        if not os.path.exists(script):
            err = f'Script file {script} does NOT exist'
            print(err)
            return False, err

        if not requirements_file:
            err = 'For R, requirements_file must be the renv.lock file'
            print(err)
            return False, err
        requirements_file = os.path.join(os.getcwd(), requirements_file)
        requirements_path = os.path.dirname(requirements_file)
        if (os.path.basename(requirements_file) != 'renv.lock'
                or not os.path.isfile(requirements_file)):
            err = f'For R, requirements_file must be an existing renv.lock: {requirements_file}'
            print(err)
            return False, err

        # Check for renv/ directory
        renv_path = os.path.join(requirements_path, "renv")
        if not os.path.exists(renv_path):
            subprocess.run(
                ["Rscript", "-e", "renv::init(bare = TRUE)"],
                cwd=requirements_path,
                check=False,
            )
        # Install dependencies into the R environment
        result_1 = subprocess.run(
            ["Rscript", "-e","renv::activate()"],
            cwd=requirements_path,
            capture_output=True,
            text=True,
            check=False
        )
        result_2 = subprocess.run(
            ["Rscript", "-e","renv::restore()"],
            cwd=requirements_path,
            capture_output=True,
            text=True,
            check=False
        )
        if result_1.returncode != 0:
            print("Error installing requirements:")
            print(result_1.stderr)
            success = False
            return success, result_1.stderr
        elif result_2.returncode != 0:
            print("Error installing requirements:")
            print(result_2.stderr)
            success = False
            return success, result_2.stderr
        else:
            print("Requirements installed successfully!")
        # Create a wrapper script with a unique name that loads renv and sources the original script
        # This ensures renv environment is active when the script runs
        unique_id = str(int(time.time() * 1000000))  # microseconds timestamp
        wrapper_script = os.path.join(requirements_path, f'.renv_wrapper_{unique_id}.R')
        with open(wrapper_script, 'w', encoding='utf-8') as f:
            # JSON string literals are valid R strings, also for paths with quotes.
            f.write(f'renv::load({json.dumps(requirements_path)})\n')
            f.write(f'source({json.dumps(script)})\n')

        # Quote paths: benchmark_command splits the command like a shell would.
        command = f"Rscript {shlex.quote(wrapper_script)}"

        return success, command

    def install_nodejs_dependencies(self, main_script, requirements_file):
        """
        Install the npm project described by ``requirements_file`` and return
        the node command for running the input script.

        Args:
            main_script (str): Main node.js script path (including the .js extension)
            requirements_file (str): The project's ``package.json``; ``npm
              install`` runs in its folder, which must contain the script.

        Returns:
            tuple: (success, command)
        """

        success = True
        script = os.path.join(os.getcwd(), main_script)
        if not os.path.exists(script):
            err = f'Script file {script} does NOT exist'
            print(err)
            return False, err

        if not requirements_file:
            err = 'For Node.js, requirements_file must be the package.json file'
            print(err)
            return False, err
        requirements_file = os.path.join(os.getcwd(), requirements_file)
        requirements_path = os.path.dirname(requirements_file)
        if (os.path.basename(requirements_file) != 'package.json'
                or not os.path.isfile(requirements_file)):
            err = f'For Node.js, requirements_file must be an existing package.json: {requirements_file}'
            print(err)
            return False, err

        # Node looks for node_modules from the script's folder upwards, so the
        # script must be inside the folder where npm installs the packages.
        project_folder = os.path.realpath(requirements_path)
        if os.path.commonpath([project_folder, os.path.realpath(script)]) != project_folder:
            err = (
                f'For Node.js, main_script must be inside the folder of package.json '
                f'({requirements_path}) so that node can find the installed packages'
            )
            print(err)
            return False, err

        result = subprocess.run(["npm", "install"], cwd=requirements_path, capture_output=True,
                                            text=True, check=False)
        if result.returncode != 0:
            print("Error installing requirements:")
            print(result.stderr)
            success = False
            return success, result.stderr
        else:
            print("Requirements installed successfully!")

        # Quote paths: benchmark_command splits the command like a shell would.
        command = f"node {shlex.quote(script)}"

        return success, command

    def _benchmark_script_docker(self, analysis_id, language, language_version,
                                 main_script, requirements_file, env_vars=None):
        """
        Benchmark a script within a Docker container.

        Args:
            analysis_id (str): A unique identifier for the analysis.
            language (str): The name of the language that the script is written.
            language_version (str): The version of language to be used in the Dockerfile.
            main_script (str): The script path inside ``cwd`` (e.g. ``main.py``
              or ``src/main.py``), or an absolute path inside ``cwd``.
            requirements_file (str): The requirements file path, given like
              ``main_script``.

        Returns:
            tuple: (run_success, dockerfile_path, results_folder_path,
              container_logs, container_metrics)
        """

        self.is_docker_exec = True
        self._validate_secure_language_version(language, language_version)
        self._require_new_analysis_output(include_container=True)
        if env_vars is None:
            env_vars = {}

        dockerfile_name = f'Dockerfile-{analysis_id}'
        execution_folder_name = self._docker_workspace()
        main_script = self._workspace_relative_path(main_script, "main_script")
        requirements_file = self._workspace_relative_path(
            requirements_file, "requirements_file"
        )
        dockerfile_paths_include = [
            {"source": "secbench", "target": "."},
            {"source": execution_folder_name, "target": f"./{execution_folder_name}"}
        ]
        results_folder_path = f'{self.cwd}/results-{analysis_id}'

        # Paths relative to the container WORKDIR; script inputs keep their
        # location inside cwd, so subfolders such as src/main.py work.
        env_variables = {
            'BENCHMARK_MODE': 'script',
            'ANALYSIS_ID': analysis_id,
            'EXPERIMENT_WORKDIR': f'./{execution_folder_name}/',
            'REQUIREMENTS_FILE': f'./{execution_folder_name}/{requirements_file}',
            'EXPERIMENT_FILE': f'./{execution_folder_name}/{main_script}',
            'RESULTS_FOLDER': f'./{execution_folder_name}/results-{analysis_id}',
            'LANGUAGE': language,
            'PROCESS_TIMEOUT': str(self.process_timeout),
            'PROCESS_WARNING_TIMEOUT': str(self.process_warning_timeout)
        }

        runtime_env = self._docker_runtime_environment(env_vars, 'script')
        context_path = self._create_docker_build_context(execution_folder_name)
        try:
            dockerfile_path = self.create_dockerfile(context_path, language,
                language_version, dockerfile_paths_include, env_variables, dockerfile_name)
        except BaseException:
            shutil.rmtree(context_path, ignore_errors=True)
            raise
        return self._run_docker_benchmark(
            analysis_id,
            dockerfile_path,
            results_folder_path,
            runtime_env,
            context_path=context_path,
        )

    def _benchmark_command_docker(self, command, analysis_id,
                                  setup_script=None, env_vars=None):
        """Benchmark a command in the configured Docker or gVisor runtime."""
        self.is_docker_exec = True
        self._require_new_analysis_output(include_container=True)
        setup_script = self._validate_setup_script(setup_script)
        execution_folder_name = self._docker_workspace()

        dockerfile_name = f'Dockerfile-{analysis_id}'
        dockerfile_paths_include = [
            {"source": "secbench", "target": "."},
            {"source": execution_folder_name, "target": f"./{execution_folder_name}"},
        ]
        results_folder_path = f'{self.cwd}/results-{analysis_id}'
        env_variables = {
            'BENCHMARK_MODE': 'command',
            'ANALYSIS_ID': analysis_id,
            'EXPERIMENT_WORKDIR': f'./{execution_folder_name}/',
            'RESULTS_FOLDER': f'./{execution_folder_name}/results-{analysis_id}',
            'PROCESS_TIMEOUT': str(self.process_timeout),
            'PROCESS_WARNING_TIMEOUT': str(self.process_warning_timeout),
        }

        runtime_env = self._docker_runtime_environment(
            env_vars,
            'command',
            command=command,
        )
        context_path = self._create_docker_build_context(execution_folder_name)
        try:
            dockerfile_path = self.create_dockerfile(
                context_path,
                'command',
                '3.12-bookworm',
                dockerfile_paths_include,
                env_variables,
                dockerfile_name,
                template_name='Dockerfile-command.j2',
                template_variables={
                    'setup_script': setup_script,
                    'execution_folder_name': execution_folder_name,
                },
            )
        except BaseException:
            shutil.rmtree(context_path, ignore_errors=True)
            raise
        return self._run_docker_benchmark(
            analysis_id,
            dockerfile_path,
            results_folder_path,
            runtime_env,
            context_path=context_path,
        )

    def benchmark_script(self, language, main_script, requirements_file, env_vars=None,
                         analysis_id=None, language_version=None):
        """
        Benchmark a Python, Node.js, or R script in the configured execution
        environment. Host mode installs the workload dependencies locally;
        Docker and gVisor modes build and run a container.

        Args:
            language (str): The name of the language the main script is written.
            main_script (str): The path to the main script to be benchmarked,
              relative to ``cwd`` (absolute paths also work on the host).
            requirements_file (str, optional): The path to the requirements-dependencies
              file, given like ``main_script``.
            env_vars (dict, optional): Environment variables for the workload.
            analysis_id (str, optional): Run identifier used in output paths.
              A unique identifier is generated when omitted.
            language_version (str, optional): Container language image version;
              required for Docker and gVisor execution.

        Returns:
            dict: Host benchmark results.
            tuple: Docker/gVisor execution status, generated Dockerfile path,
              results folder, container logs, and final in-memory metric chunk.
        """

        if self.execution_environment != 'host':
            analysis_id = self._configure_analysis(analysis_id)
            missing = []
            if not language_version:
                missing.append('language_version')
            if missing:
                raise ValueError(
                    f"{', '.join(missing)} required when execution_environment "
                    f"is '{self.execution_environment}'."
                )
            return self._benchmark_script_docker(
                analysis_id=analysis_id,
                language=language,
                language_version=language_version,
                main_script=main_script,
                requirements_file=requirements_file,
                env_vars=env_vars,
            )

        analysis_id = self._configure_analysis(analysis_id)
        self._require_new_analysis_output()
        main_script = self._resolve_workload_path(main_script)
        requirements_file = self._resolve_workload_path(requirements_file)

        success = False
        results = {'exit_status': -1}

        if env_vars is None:
            env_vars = {}
        if language == 'python':
            print('Creating venv and installing requirements ...')
            venv_installer = VenvInstaller()
            success, command = venv_installer.create_venv(main_script=main_script,
                                                      requirements=requirements_file)
        elif language == 'node.js':
            # npm installs into the folder of package.json (requirements_file).
            project_path = os.path.dirname(requirements_file or main_script)
            folder_path = os.path.join(project_path, "node_modules")
            node_modules_exists = os.path.exists(folder_path)
            print('Installing node.js requirements ...')
            success, command = self.install_nodejs_dependencies(
                main_script=main_script, requirements_file=requirements_file
            )
        elif language == 'r':
            # The renv project is the folder of renv.lock (requirements_file).
            project_path = os.path.dirname(requirements_file or main_script)
            folder_path = os.path.join(project_path, "renv")
            Rprofile_path = os.path.join(project_path, ".Rprofile")
            # Check if renv/ folder and .Rprofile file exist
            renv_exists = os.path.exists(folder_path)
            Rprofile_exists = os.path.exists(Rprofile_path)
            print('Installing R requirements ...')
            success, command = self.install_R_dependencies(
                main_script=main_script, requirements_file=requirements_file
            )
        else:
            command = f"Unsupported script language: {language}"

        if success is not True or command is None:
            error = command if success is not True else "Command is NONE"
            self.shared_process_dict.update({
                "target_process_pid": -1,
                "execution_start": -1,
                "execution_end": -1,
                "sample_milliseconds": deque([]),
                "cpu_percentages": deque([]),
                "memory_values": deque([]),
                "io_values": deque([]),
                "exit_status": -1,
                "std_out": None,
                "err_out": str(error),
                "terminated": False,
                "skip_benchmarking": True,
            })
            if self.save_to_file:
                self._export_metadata_json()
            results = self.get_raw_results()
        else:
            results = self.benchmark_command(command, env_vars, analysis_id=analysis_id)

        if language == 'python':
            venv_installer.remove_venv()
        elif language == 'node.js':
            # Remove only what SecBench created; keep a workload's own node_modules.
            if os.path.exists(folder_path) and not node_modules_exists:
                shutil.rmtree(folder_path)
        elif language == 'r':
            # A successful command is "Rscript <quoted wrapper path>".
            script_path = shlex.split(command) if success is True else []
            if len(script_path) > 1 and script_path[0] == "Rscript":
                os.remove(script_path[1])
            if os.path.exists(folder_path) and not renv_exists:
                shutil.rmtree(folder_path)
            if os.path.exists(Rprofile_path) and not Rprofile_exists:
                os.remove(Rprofile_path)
        return results

    def benchmark_command(self, command, env_vars=None, analysis_id=None,
                          setup_script=None):
        """
        Benchmark a shell command by monitoring its hardware usage and execution metrics.

        Args:
            command (str): The shell command to benchmark, e.g. 'python3 script.py'
            env_vars (dict, optional): Environment variables for the command.
            analysis_id (str, optional): Run identifier used in output paths.
              A unique identifier is generated when omitted.
            setup_script (str, optional): Trusted setup file relative to ``cwd``.
              It runs during container image construction and is not measured.
              This option is available only for Docker and gVisor execution.

        Returns:
            dict: Host raw results containing hardware metrics and execution data.
            tuple: Docker/gVisor execution status, generated Dockerfile path,
              results folder, container logs, and final in-memory metric chunk.

        Raises:
            Exception: Any non-timeout related exceptions during execution
        """

        if not isinstance(command, str) or not command.strip():
            raise ValueError("command must be a non-empty string")

        if self.execution_environment != 'host':
            analysis_id = self._configure_analysis(analysis_id)
            return self._benchmark_command_docker(
                command=command,
                analysis_id=analysis_id,
                setup_script=setup_script,
                env_vars=env_vars,
            )

        if setup_script is not None:
            raise ValueError(
                "setup_script is available only for Docker or gVisor command execution"
            )

        self._configure_analysis(analysis_id)
        self._require_new_analysis_output()
        if env_vars is None:
            env_vars = {}

        if self.save_to_file or self.streaming_mode:
            self.update_interval = int(os.getenv('UPDATE_INTERVAL', '5'))

        self._setup_secbench()

        # Initialize a sharable (among processes) dictionary
        # TODO: Check if this should stay here or move to the constructor?
        # What if we call benchmark command 2 times?
        self._init_shared_dict()

        commands_list = shlex.split(command)

        # Start the monitoring processes
        print("Starting monitoring processes")
        hardware_usage_monitor = _MP_CONTEXT.Process(target=self._run_hardware_collector)
        # network_usage_monitor = multiprocessing.Process(target = self.collect_network_usage)

        hardware_usage_monitor.start()
        # network_usage_monitor.start()

        # Start the master/target/monitored process
        process_env = os.environ.copy()
        if self.is_docker_exec:
            # The measured workload must not receive the broker credentials;
            # SecBench keeps them in its own environment for streaming.
            for key in ("AMQP_URL", "QUEUE_EXPIRATION_MINUTES"):
                process_env.pop(key, None)
        process_env.update(env_vars)

        print("Starting target process")
        try:
            master_process = psutil.Popen(
                commands_list,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=self.cwd,
                env=process_env,
            )
        except (OSError, ValueError) as error:
            self.shared_process_dict["execution_start"] = -1
            self.shared_process_dict["execution_end"] = -1
            self.shared_process_dict["exit_status"] = -1
            self.shared_process_dict["terminated"] = False
            self.shared_process_dict["std_out"] = None
            self.shared_process_dict["err_out"] = str(error)
            self.shared_process_dict["skip_benchmarking"] = True
            hardware_usage_monitor.join()
            if self.save_to_file and not self.is_docker_exec:
                self._export_metadata_json()
            raise
        execution_start = current_milli_time()

        if not self.shared_process_dict["skip_benchmarking"]:
            self.shared_process_dict["target_process_pid"] = master_process.pid

        self.shared_process_dict["execution_start"] = execution_start

        # Start the timer thread. This will only through a warning after PROCESS_WARNING_TIMEOUT (s)
        timeout_handler = TimeoutHandler(timeout=self.process_warning_timeout,
                                         handler_type="Warning")
        stop_flag = threading.Event()
        timer_thread = threading.Thread(target=timeout_handler.timeout_handler,
                                        args=(master_process, stop_flag))
        timer_thread.start()

        # Docker stop sends SIGTERM to the container entrypoint. The generated
        # wrapper forwards it to this process so the target and metric collector
        # can finish cleanly instead of losing their final buffered output.
        previous_sigterm_handler = None
        if (self.is_docker_exec and
                threading.current_thread() is threading.main_thread()):
            previous_sigterm_handler = signal.getsignal(signal.SIGTERM)
            signal.signal(signal.SIGTERM, _raise_container_stop_requested)

        # Wait for the target process to finish
        try:
            outdata, errdata = master_process.communicate(timeout=self.process_timeout)
        except (subprocess.TimeoutExpired, _ContainerStopRequested, KeyboardInterrupt) as stop_error:
            if isinstance(stop_error, KeyboardInterrupt):
                print("\nCtrl+C received — stopping the target process")
            termination_mode = self._terminate_process_tree(master_process)
            try:
                outdata, errdata = master_process.communicate(timeout=1)
            except (subprocess.TimeoutExpired, ValueError):
                if isinstance(stop_error, subprocess.TimeoutExpired):
                    outdata = stop_error.output or b''
                    errdata = stop_error.stderr or b''
                else:
                    outdata = b''
                    errdata = b''

            outdata = self._decode_subprocess_output(outdata)
            errdata = self._decode_subprocess_output(errdata)
            self.shared_process_dict['execution_end'] = current_milli_time()
            self.shared_process_dict['exit_status'] = -1
            self.shared_process_dict['terminated'] = True
            self.shared_process_dict['std_out'] = outdata
            self.shared_process_dict['err_out'] = errdata
            if isinstance(stop_error, subprocess.TimeoutExpired):
                stop_reason = "Timed-out"
            elif isinstance(stop_error, KeyboardInterrupt):
                stop_reason = "Interrupted (Ctrl+C)"
            else:
                stop_reason = "Container-stopped"
            print(f"{stop_reason} process tree termination: {termination_mode}")
        else:
            outdata = self._decode_subprocess_output(outdata)
            errdata = self._decode_subprocess_output(errdata)
            exit_status = master_process.wait()

            self.shared_process_dict['execution_end'] = current_milli_time()
            self.shared_process_dict['exit_status'] = exit_status
            self.shared_process_dict['terminated'] = False
            self.shared_process_dict['std_out'] = outdata
            self.shared_process_dict['err_out'] = errdata
        finally:
            if previous_sigterm_handler is not None:
                signal.signal(signal.SIGTERM, previous_sigterm_handler)

        print("Target process finished")

        # Terminate the timing warning thread
        stop_flag.set()
        timer_thread.join()
        print('Timeout warning thread terminated')

        # Wait for the monitoring processes to finish
        hardware_usage_monitor.join()
        # network_usage_monitor.join()

        print("Monitoring processes finished")

        if self.save_to_file and not self.is_docker_exec:
            self._export_metadata_json()

        return self.get_raw_results()

    @staticmethod
    def _decode_subprocess_output(data):
        """Decode captured subprocess output while preserving text inputs."""
        if data is None:
            return ''
        if isinstance(data, bytes):
            return data.decode(sys.stdout.encoding or 'utf-8', errors='replace')
        return data

    @staticmethod
    def _terminate_process_tree(master_process, grace_period=5.0):
        """Terminate a SecBench-launched process tree and reap its root."""
        try:
            root = psutil.Process(master_process.pid)
        except psutil.NoSuchProcess:
            root = None
            descendants = []
        else:
            try:
                descendants = root.children(recursive=True)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                descendants = []

        processes = descendants + ([root] if root is not None else [])
        for process in processes:
            try:
                process.terminate()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass

        _, alive = psutil.wait_procs(processes, timeout=grace_period)
        forced = bool(alive)
        for process in alive:
            try:
                process.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        if alive:
            psutil.wait_procs(alive, timeout=grace_period)

        try:
            master_process.wait(timeout=grace_period)
        except (psutil.NoSuchProcess, psutil.TimeoutExpired, subprocess.TimeoutExpired):
            try:
                master_process.kill()
                master_process.wait(timeout=grace_period)
                forced = True
            except (psutil.NoSuchProcess, psutil.TimeoutExpired, subprocess.TimeoutExpired):
                forced = True

        return "forced" if forced else "graceful"

    def benchmark_system(self, analysis_id=None, append=True):
        """
        Monitor whole-system hardware usage with no target process.

        Collects system-wide CPU, memory, disk I/O, and network metrics.
        No process is launched or attached. Runs indefinitely until the user
        presses Ctrl+C, at which point results are returned.

        Args:
            analysis_id (str, optional): Run identifier used in output paths.
              A unique identifier is generated when omitted.
            append (bool, optional): Append to existing system telemetry for
              this ID. Defaults to ``True``.

        Returns:
            dict: Raw results containing system-wide metrics.
        """
        self._configure_analysis(analysis_id)
        if not append:
            self._require_new_analysis_output()
        self._setup_secbench()
        self._init_shared_dict()

        if self.save_to_file or self.streaming_mode:
            self.update_interval = int(os.getenv('UPDATE_INTERVAL', '5'))

        # Start the monitoring process — skip the PID spin-wait
        print("Starting system monitoring (press Ctrl+C to stop)")
        hardware_usage_monitor = _MP_CONTEXT.Process(
            target=self._run_hardware_collector,
            kwargs={"system_only": True}
        )
        hardware_usage_monitor.start()

        self.shared_process_dict["execution_start"] = current_milli_time()

        # Block until user presses Ctrl+C
        try:
            while True:
                time.sleep(self.interval)
        except KeyboardInterrupt:
            print("\nCtrl+C received — stopping system monitoring")

        self.shared_process_dict["execution_end"] = current_milli_time()
        self.shared_process_dict["exit_status"] = 0
        self.shared_process_dict["terminated"] = False
        self.shared_process_dict["std_out"] = None
        self.shared_process_dict["err_out"] = None

        # Wait for the monitoring process to finish its current sample and flush
        hardware_usage_monitor.join()

        print("System monitoring finished")
        return self.get_raw_results()

    def benchmark_targets(self, pids=None, containers=None, duration=None,
                          analysis_id=None, append=True):
        """
        Monitor existing host processes, Docker containers, or both.

        Process and container measurements remain separate. Compatible totals are
        exposed in the ``aggregated_metrics`` field.

        Args:
            pids (list[int], optional): List of host process IDs to monitor.
            containers (list[str|docker.models.containers.Container], optional): Containers to monitor.
            duration (float, optional): Stop after this many seconds and flush
                pending output. By default, PID monitoring ends when a root PID
                exits and container-only monitoring ends on Ctrl+C.
            analysis_id (str, optional): Run identifier used in output paths.
              A unique identifier is generated when omitted.
            append (bool, optional): Append to existing target telemetry for
              this ID. Defaults to ``True``.

        Returns:
            dict: Raw process/system results plus container and compatible aggregate
                metrics when at least one container is available.

        Raises:
            ValueError: If no target is supplied, the duration is invalid, or
              any requested PID is invalid or inaccessible.
        """
        if pids is None:
            pids = []
        if containers is None:
            containers = []
        if not pids and not containers:
            raise ValueError("At least one PID or container must be provided")
        if duration is not None and duration <= 0:
            raise ValueError("duration must be greater than zero")

        valid_pids = []
        invalid_pids = []
        for pid in pids:
            try:
                process = psutil.Process(pid)
                if process.is_running():
                    valid_pids.append(pid)
                else:
                    invalid_pids.append(pid)
            except (psutil.NoSuchProcess, psutil.AccessDenied, TypeError, ValueError):
                invalid_pids.append(pid)

        if invalid_pids:
            raise ValueError(
                "Cannot start target monitoring; invalid or inaccessible PID(s): "
                f"{invalid_pids}"
            )

        valid_pids = self._independent_root_pids(valid_pids)
        self._configure_analysis(analysis_id)
        if not append:
            self._require_new_analysis_output()

        if containers:
            client = self._require_docker() if any(isinstance(container, str) for container in containers) else None
            for container in containers:
                container_obj = client.containers.get(container) if isinstance(container, str) else container
                self.resolve_container_cgroup(container_obj)

        self._setup_secbench()
        self._init_shared_dict()

        if self.save_to_file or self.streaming_mode:
            self.update_interval = int(os.getenv('UPDATE_INTERVAL', '5'))

        self._validate_target_sources_do_not_overlap(valid_pids, containers)

        print("Starting unified single-loop hardware monitoring")
        hardware_usage_monitor = _MP_CONTEXT.Process(
            target=self._run_hardware_collector,
            kwargs={"system_only": False, "target_containers": containers}
        )
        hardware_usage_monitor.start()

        execution_start = current_milli_time()
        if valid_pids:
            self.shared_process_dict["target_process_pid"] = valid_pids
        else:
            self.shared_process_dict["target_process_pid"] = -1

        self.shared_process_dict["execution_start"] = execution_start

        try:
            if valid_pids:
                self._wait_for_pid_exit(valid_pids, timeout=duration)
            else:
                if duration is None:
                    while True:
                        if self.shared_process_dict['exit_status'] is not None:
                            break
                        time.sleep(self.interval)
                else:
                    deadline = time.monotonic() + duration
                    while True:
                        if self.shared_process_dict['exit_status'] is not None:
                            break
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        time.sleep(min(self.interval, remaining))
        except KeyboardInterrupt:
            print("\nMonitoring stopped by user.")

        self.shared_process_dict["execution_end"] = current_milli_time()
        if self.shared_process_dict["exit_status"] is None:
            self.shared_process_dict["exit_status"] = 0
        self.shared_process_dict["terminated"] = False
        hardware_usage_monitor.join()

        return self.get_raw_results()

    def _validate_target_sources_do_not_overlap(self, pids, containers):
        """Reject a host PID that is already accounted by a selected container."""
        if not pids or not containers:
            return

        container_ids = []
        client = self._require_docker() if any(isinstance(container, str) for container in containers) else None
        for container in containers:
            try:
                container_obj = (
                    client.containers.get(container)
                    if isinstance(container, str)
                    else container
                )
                container_id = getattr(container_obj, "id", "")
                if container_id:
                    container_ids.append(container_id)
            except Exception:
                # Accessibility is reported by the collector; it is not overlap.
                continue

        overlapping_pids = []
        for pid in pids:
            try:
                with open(f"/proc/{pid}/cgroup", encoding="utf-8") as cgroup_file:
                    membership = cgroup_file.read()
            except (OSError, PermissionError):
                continue
            if any(container_id in membership for container_id in container_ids):
                overlapping_pids.append(pid)

        if overlapping_pids:
            raise ValueError(
                "Target metrics would double-count PID(s) already inside a selected "
                f"container: {overlapping_pids}"
            )

    def _wait_for_pid_exit(self, pids, timeout=None):
        """
        Poll a list of PIDs until any one exits.

        Args:
            pids (list[int]): PIDs to monitor.
            timeout (float, optional): Maximum seconds to wait. ``None`` waits
                until a process exits.

        Returns:
            bool: ``True`` when a PID exited, or ``False`` when the timeout
                elapsed first.
        """
        processes = {}
        for pid in pids:
            try:
                processes[pid] = psutil.Process(pid)
            except psutil.NoSuchProcess:
                # PID already gone — treat as normal exit
                return True

        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.shared_process_dict.get('exit_status') is not None:
                return False

            for pid, proc in processes.items():
                try:
                    if not proc.is_running():
                        print(f"PID {pid} has exited")
                        return True
                    if proc.status() == psutil.STATUS_ZOMBIE:
                        print(f"PID {pid} is zombie, treating as exited")
                        return True
                except psutil.NoSuchProcess:
                    print(f"PID {pid} no longer exists")
                    return True

            if deadline is not None and time.monotonic() >= deadline:
                return False

            time.sleep(self.interval)

    @staticmethod
    def _independent_root_pids(pids):
        """Return unique PIDs that are not descendants of another input PID."""
        unique_pids = list(dict.fromkeys(pids))
        selected = set(unique_pids)
        independent = []

        for pid in unique_pids:
            try:
                ancestor_pids = {parent.pid for parent in psutil.Process(pid).parents()}
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                # Validation already established that the PID was accessible.
                # Keep it if ancestry changes or becomes unavailable meanwhile.
                independent.append(pid)
                continue

            selected_ancestors = ancestor_pids & selected
            if selected_ancestors:
                print(
                    f"PID {pid} is a descendant of selected PID "
                    f"{min(selected_ancestors)}; monitoring it through the root instead"
                )
                continue
            independent.append(pid)

        return independent

    def _init_metrics(self, system_only=False, include_container_metrics=False,
                      individual_container_keys=None):
        """Initialize a fresh metrics dict with empty deques."""
        metrics = {
            "sample_milliseconds": deque([]),
            # System-wide metrics
            "sys_cpu_times": deque([]),
            "sys_cpu_percent": deque([]),
            "sys_cpu_times_percent": deque([]),
            "sys_cpu_stats": deque([]),
            "sys_cpu_freq": deque([]),
            "sys_virtual_memory": deque([]),
            "sys_swap_memory": deque([]),
            "sys_disk_io_counters": deque([]),
            "sys_net_io_counters": deque([]),
        }
        if self.gpu_available:
            metrics["sys_gpu"] = deque([])
        if not system_only:
            metrics.update({
                "cpu_percentages": deque([]),
                "memory_values": deque([]),
                "io_values": deque([]),
                "cpu_times": deque([]),
                "ctx_switches": deque([]),
                "num_threads": deque([]),
                "num_fds": deque([]),
                "nice": deque([]),
                "ionice": deque([]),
                "status": deque([]),
                "gids": deque([]),
                "uids": deque([]),
                "ppid": deque([]),
                "name": deque([]),
                "cpu_num": deque([]),
                "create_time": deque([]),
                "terminal": deque([]),
                "username": deque([]),
            })
            if self.gpu_available:
                metrics["gpu_process"] = deque([])
        if include_container_metrics:
            metrics["container_metrics"] = deque([])
            metrics["aggregated_metrics"] = deque([])
            for key in individual_container_keys or []:
                metrics[key] = deque([])
        return metrics

    @staticmethod
    def _container_metric_slug(name):
        """Convert a Docker name into a stable CSV-column component."""
        slug = re.sub(r"[^A-Za-z0-9]+", "_", str(name)).strip("_").lower()
        return slug or "container"

    @classmethod
    def _individual_container_descriptors(cls, containers):
        """Assign a unique per-container metric namespace for one target run."""
        descriptors = []
        used_keys = set()
        for index, container in enumerate(containers, start=1):
            container_id = str(getattr(container, "id", container))
            container_name = str(
                getattr(container, "name", None) or container_id or f"container_{index}"
            )
            slug = cls._container_metric_slug(container_name)
            key_stem = f"container_{slug}"
            if f"{key_stem}_metrics" in used_keys:
                id_slug = cls._container_metric_slug(container_id)[:12]
                key_stem = f"container_{slug}_{id_slug}"
            suffix = 2
            unique_key = f"{key_stem}_metrics"
            while unique_key in used_keys:
                unique_key = f"{key_stem}_{suffix}_metrics"
                suffix += 1
            used_keys.add(unique_key)
            descriptors.append({
                "container": container,
                "container_id": container_id,
                "container_name": container_name,
                "metric_key": unique_key,
            })
        return descriptors

    @classmethod
    def _individual_container_sample(cls, descriptor, available=False,
                                     values=None):
        """Build a fixed-schema sample for one selected container."""
        sample = {
            "container_id": descriptor["container_id"],
            "container_name": descriptor["container_name"],
            "available": bool(available),
        }
        sample.update({key: None for key in cls.TARGET_CONTAINER_METRIC_FIELDS})
        if values:
            sample.update(values)
        return sample

    @staticmethod
    def _aggregate_target_sample(cpu_percentage, cpu_time_data, memory_data,
                                 io_data, num_threads_data, container_data):
        """Combine only process and cgroup fields with compatible definitions."""
        return {
            "cpu_percent": cpu_percentage + container_data["cpu_percent"],
            "user_seconds": cpu_time_data["user"] + container_data["user_seconds"],
            "system_seconds": cpu_time_data["system"] + container_data["system_seconds"],
            "memory_total_estimate": memory_data["pss"] + container_data["memory_current"],
            "memory_swap": memory_data["swap"] + container_data["memory_swap"],
            "io_read_bytes": io_data["read_bytes"] + container_data["io_read_bytes"],
            "io_write_bytes": io_data["write_bytes"] + container_data["io_write_bytes"],
            "tasks_current": num_threads_data + container_data["tasks_current"],
        }

    def _record_unavailable_container(self, container, timestamp, error):
        """Record a failed target sample and classify whether it can recover."""
        container_id = getattr(container, "id", str(container))
        container_name = getattr(container, "name", container_id)
        try:
            container.reload()
            status = getattr(container, "status", None) or "unknown"
        except Exception as docker_error:  # Docker exposes transport-specific errors.
            response = getattr(docker_error, "response", None)
            removed = (
                docker_error.__class__.__name__ == "NotFound"
                or getattr(response, "status_code", None) == 404
            )
            status = "removed" if removed else "unknown"

        permanent = status in {"removed", "removing", "dead"}
        if status == "removed":
            reason = "container_removed"
        elif permanent:
            reason = "permanent_container_state"
        elif status == "unknown":
            reason = "docker_unavailable"
        else:
            reason = "cgroup_unavailable"

        if self.save_to_file:
            os.makedirs(self.results_folder_path, exist_ok=True)
            path = os.path.join(
                self.results_folder_path,
                f"container_unavailable-{self.analysis_id}.jsonl",
            )
            event = {
                "sample_milliseconds": timestamp,
                "container_id": container_id,
                "container_name": container_name,
                "status": status,
                "reason": reason,
                "error": str(error),
            }
            with open(path, "a", encoding="utf-8") as event_file:
                event_file.write(json.dumps(event) + "\n")

        description = f"{container_name} ({container_id}): {reason} ({status})"
        return permanent, description

    def _run_hardware_collector(self, **kwargs):
        """Entry point of the collector child process.

        A terminal sends Ctrl+C to every process in its foreground group. The
        collector ignores it so it can still save its last CSV/AMQP batch; the
        main process handles Ctrl+C and stops the collector via ``exit_status``.
        """
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        self.collect_hardware_usage(**kwargs)

    def collect_hardware_usage(self, system_only=False, target_containers=None):
        ''' Collects the process resource usage of CPU, RAM and I/O counters '''
        if target_containers is None:
            target_containers = []

        container_objs = []
        client = self._require_docker() if any(isinstance(container, str) for container in target_containers) else None
        for c_ref in target_containers:
            try:
                if isinstance(c_ref, str):
                    c_obj = client.containers.get(c_ref)
                else:
                    c_obj = c_ref
                container_objs.append(c_obj)
            except Exception as e:
                print(f"Container {c_ref} not accessible: {e}")

        container_states = {}

        # Wait for the process to start (skipped in system-only or container-only mode)
        if not system_only and not container_objs:
            while self.shared_process_dict["target_process_pid"] == -1:
                if self.shared_process_dict["skip_benchmarking"]:
                    return

        target_process_pid = self.shared_process_dict["target_process_pid"]


        # Determine root processes based on mode:
        # - PID mode: target_process_pid is a list of PIDs
        # - Command mode: target_process_pid is a single int
        if self.shared_process_dict["target_process_pid"] == -1:
            root_processes = []
        elif isinstance(target_process_pid, list):
            root_processes = []
            for pid in target_process_pid:
                try:
                    root_processes.append(psutil.Process(pid))
                except psutil.NoSuchProcess:
                    print(f"PID {pid} no longer exists at monitor start")
            if not root_processes:
                print("No valid processes to monitor")
                return
        else:
            root_processes = []
            for _ in range(20):  # Retry up to 2 seconds
                try:
                    root_processes = [psutil.Process(target_process_pid)]
                    break
                except psutil.NoSuchProcess:
                    time.sleep(0.1)
            if not root_processes:
                print(f"Target process PID {target_process_pid} never became visible to psutil")
                return

        # GPU init — availability already checked in __init__, just open handles here
        gpu_handles = []
        if self.gpu_available:
            try:
                pynvml.nvmlInit()
                gpu_count = pynvml.nvmlDeviceGetCount()
                gpu_handles = [pynvml.nvmlDeviceGetHandleByIndex(i) for i in range(gpu_count)]
                print(f"GPU monitoring enabled: {gpu_count} device(s) found")
            except pynvml.NVMLError as e:
                print(f"GPU monitoring disabled: {e}")

        include_container_metrics = bool(container_objs)
        individual_containers = self._individual_container_descriptors(container_objs)
        individual_container_keys = [
            descriptor["metric_key"] for descriptor in individual_containers
        ]
        metrics = self._init_metrics(
            system_only=system_only,
            include_container_metrics=include_container_metrics,
            individual_container_keys=individual_container_keys,
        )

        monitoring_process_children_set = set()
        monitoring_process_children = []

        last_data_exportation = time.time()

        connection, channel = None, None
        amqp_buffer = []
        if self.streaming_mode:
            connection, channel = self._connect_to_AMQP()

        while True:
            # Exit condition: break if any root process exited or exit_status was set
            if self._target_process_exited():
                break

            any_root_exited = False
            for p in root_processes:
                if not p.is_running():
                    any_root_exited = True
                    break
            if any_root_exited:
                break

            permanent_container_losses = []
            try:
                # Initialize accumulators for this sample
                cpu_percentage = 0
                cpu_time_data = {'user': 0, 'system': 0, 'iowait': 0}
                memory_data = {
                    'rss': 0, 'uss': 0, 'vms': 0, 'shared': 0, 'text': 0,
                    'data': 0, 'pss': 0, 'swap': 0
                }
                io_data = {
                    'read_chars': 0, 'write_chars': 0, 'read_bytes': 0,
                    'write_bytes': 0, 'read_count': 0, 'write_count': 0
                }
                ctx_switches_data = {'voluntary': 0, 'involuntary': 0}
                num_threads_data = 0
                num_fds_data = 0
                nice_data = 0
                total_process_count = 0
                status_data = []
                ionice_data = []
                gids_data = []
                uids_data = []
                ppid_data = []
                name_data = []
                cpu_num_data = []
                create_time_data = []
                terminal_data = []
                username_data = []

                # Collect from each root process and its children
                for p in root_processes:
                    if not p.is_running():
                        continue

                    # Use oneshot to cache the values of each Process.function() called multiple times
                    with p.oneshot():
                        # CPU metrics
                        cpu_percentage += call_attr_safe(p, 'cpu_percent', 0)
                        cpu_time_info = call_attr_safe(p, 'cpu_times')
                        cpu_time_data['user'] += getattr(cpu_time_info, 'user', 0)
                        cpu_time_data['system'] += getattr(cpu_time_info, 'system', 0)
                        cpu_time_data['iowait'] += getattr(cpu_time_info, 'iowait', 0)

                        # Memory metrics - expanded
                        mem_info = call_attr_safe(p, 'memory_full_info')
                        for key in memory_data:
                            memory_data[key] += getattr(mem_info, key, 0)

                        # I/O metrics
                        io_data = add_dict_values(io_data, self._read_io(p))

                        # Context switches
                        ctw_switches_info = call_attr_safe(p, 'num_ctx_switches')
                        ctx_switches_data['voluntary'] += getattr(ctw_switches_info, 'voluntary', 0)
                        ctx_switches_data['involuntary'] += getattr(ctw_switches_info, 'involuntary', 0)

                        # Number of threads
                        num_threads_data += call_attr_safe(p, 'num_threads', 0)

                        # Number of file descriptors
                        num_fds_data += call_attr_safe(p, 'num_fds', 0)

                        # Process priority
                        nice_data += call_attr_safe(p, 'nice', 0)
                        total_process_count += 1

                        # Not-aggregated process metrics
                        status_data.append(call_attr_safe(p, 'status'))
                        if not self.exclude_non_aggregated:
                            ionice_data.append(ionice_to_dict(call_attr_safe(p, 'ionice')))
                            gids_data.append(call_attr_safe(p, 'gids', default=None, as_dict=True))
                            uids_data.append(call_attr_safe(p, 'uids', default=None, as_dict=True))
                            ppid_data.append(call_attr_safe(p, 'ppid'))
                            name_data.append(call_attr_safe(p, 'name'))
                            cpu_num_data.append(call_attr_safe(p, 'cpu_num', None))
                            create_time_data.append(call_attr_safe(p, 'create_time'))
                            terminal_data.append(call_attr_safe(p, 'terminal'))
                            username_data.append(call_attr_safe(p, 'username'))

                        # Process children metrics aggregation
                        current_children = p.children(recursive=True)
                        for child in current_children:
                            if child in monitoring_process_children_set:
                                # Accessing the child directly does not seem to work,
                                # instead access the first instance of the child stored in the list.
                                index_child = monitoring_process_children.index(child)
                                target_child_process = monitoring_process_children[index_child]

                                with target_child_process.oneshot():
                                    if not target_child_process.is_running():
                                        continue

                                    # Aggregate child CPU percentage
                                    cpu_percentage += call_attr_safe(target_child_process, 'cpu_percent', 0)

                                    # Aggregate child CPU times
                                    child_cpu_time = call_attr_safe(target_child_process, 'cpu_times')

                                    if child_cpu_time is not None:
                                        child_cpu_time = remove_dict_keys(child_cpu_time._asdict(), ['children_user', 'children_system'])
                                        cpu_time_data = add_dict_values(cpu_time_data, child_cpu_time)


                                    # Aggregate child Memory times
                                    child_mem_info = call_attr_safe(target_child_process, 'memory_full_info')
                                    for key in memory_data:
                                        memory_data[key] += getattr(child_mem_info, key, 0)

                                    # Aggregate child I/O times
                                    io_data = add_dict_values(io_data, self._read_io(target_child_process))

                                    # Aggregate child context switches
                                    child_ctx_switches_data = call_attr_safe(
                                        target_child_process,
                                        'num_ctx_switches', {'voluntary': 0, 'involuntary': 0}
                                    )
                                    child_ctx_switches_data = get_dict_safe(child_ctx_switches_data)
                                    ctx_switches_data = add_dict_values(ctx_switches_data, child_ctx_switches_data)

                                    # Aggregate child number of threads
                                    num_threads_data += call_attr_safe(target_child_process, 'num_threads', 0)

                                    # Aggregate child number of file descriptors
                                    num_fds_data += call_attr_safe(target_child_process, 'num_fds', 0)

                                    # Aggregate child process priority
                                    nice_data += call_attr_safe(target_child_process, 'nice', 0)
                                    total_process_count += 1

                                    # Append non-aggregated metrics
                                    status_data.append(call_attr_safe(target_child_process, 'status'))
                                    if not self.exclude_non_aggregated:
                                        ionice_data.append(ionice_to_dict(call_attr_safe(target_child_process, 'ionice')))
                                        gids_data.append(call_attr_safe(target_child_process, 'gids'))
                                        uids_data.append(call_attr_safe(target_child_process, 'uids'))
                                        ppid_data.append(call_attr_safe(target_child_process, 'ppid'))
                                        name_data.append(call_attr_safe(target_child_process, 'name'))
                                        cpu_num_data.append(call_attr_safe(target_child_process, 'cpu_num'))
                                        create_time_data.append(call_attr_safe(target_child_process, 'create_time'))
                                        terminal_data.append(call_attr_safe(target_child_process, 'terminal'))
                                        username_data.append(call_attr_safe(target_child_process, 'username'))
                            else:
                                # Add children not already in our monitoring_process_children
                                monitoring_process_children_set.add(child)
                                monitoring_process_children.append(child)

                timestamp = current_milli_time()

                container_data = None
                if include_container_metrics:
                    container_data = {
                        "available_containers": 0,
                        "cpu_percent": 0.0,
                        "user_seconds": 0.0,
                        "system_seconds": 0.0,
                        "memory_current": 0,
                        "memory_anon": 0,
                        "memory_file": 0,
                        "memory_swap": 0,
                        "memory_active_anon": 0,
                        "memory_inactive_anon": 0,
                        "memory_active_file": 0,
                        "memory_inactive_file": 0,
                        "memory_pgfault": 0,
                        "memory_pgmajfault": 0,
                        "io_read_bytes": 0,
                        "io_write_bytes": 0,
                        "io_read_operations": 0,
                        "io_write_operations": 0,
                        "tasks_current": 0,
                        "network_rx_bytes": 0,
                        "network_tx_bytes": 0,
                        "network_rx_packets": 0,
                        "network_tx_packets": 0,
                        "network_rx_dropped": 0,
                        "network_tx_dropped": 0,
                        "network_rx_errors": 0,
                        "network_tx_errors": 0,
                    }

                # Keep container values separate from the process accumulators.
                for descriptor in individual_containers:
                    c_obj = descriptor["container"]
                    c_name = getattr(c_obj, "id", getattr(c_obj, "name", "container"))
                    c_prev_state = container_states.get(c_name)
                    try:
                        c_m, new_state = self.sample_container_tick(c_obj, c_prev_state)
                    except CgroupTelemetryError as error:
                        # A restart may move the same container to a new cgroup.
                        container_states.pop(c_name, None)
                        permanent, description = self._record_unavailable_container(
                            c_obj,
                            timestamp,
                            error,
                        )
                        if permanent:
                            permanent_container_losses.append(description)
                        metrics[descriptor["metric_key"]].append(
                            self._individual_container_sample(descriptor)
                        )
                        continue

                    container_states[c_name] = new_state
                    metrics[descriptor["metric_key"]].append(
                        self._individual_container_sample(
                            descriptor,
                            available=True,
                            values=c_m,
                        )
                    )
                    container_data["available_containers"] += 1
                    for key, value in c_m.items():
                        container_data[key] += value

                metrics["sample_milliseconds"].append(timestamp)
                if not system_only:
                    metrics["cpu_percentages"].append(cpu_percentage)
                    metrics["memory_values"].append(memory_data)
                    metrics["io_values"].append(io_data)

                    metrics["cpu_times"].append(cpu_time_data)
                    metrics["ctx_switches"].append(ctx_switches_data)
                    metrics["num_threads"].append(num_threads_data)
                    metrics["num_fds"].append(num_fds_data)
                    metrics["nice"].append(nice_data / max(total_process_count, 1))  # Mean Nice
                    metrics["status"].append(status_data)
                    if not self.exclude_non_aggregated:
                        metrics["ionice"].append(ionice_data)
                        metrics["gids"].append(gids_data)
                        metrics["uids"].append(uids_data)
                        metrics["ppid"].append(ppid_data)
                        metrics["name"].append(name_data)
                        metrics["cpu_num"].append(cpu_num_data)
                        metrics["create_time"].append(create_time_data)
                        metrics["terminal"].append(terminal_data)
                        metrics["username"].append(username_data)

                if include_container_metrics:
                    metrics["container_metrics"].append(container_data)
                    metrics["aggregated_metrics"].append(
                        self._aggregate_target_sample(
                            cpu_percentage,
                            cpu_time_data,
                            memory_data,
                            io_data,
                            num_threads_data,
                            container_data,
                        )
                    )

                # System-wide metrics (skipped when running Docker container execution)
                if not self.is_docker_exec:
                    for key, value in sample_host_metrics().items():
                        metrics[key].append(value)

                # GPU metrics — aggregated across all devices into a single dict per sample
                if self.gpu_available:
                    pid_set = set()
                    if not system_only:
                        pid_set = {p.pid for p in root_processes if p.is_running()}
                        pid_set.update(c.pid for c in monitoring_process_children)

                    # System-wide accumulators
                    sys_gpu_util_sum = 0
                    sys_gpu_mem_util_sum = 0
                    sys_gpu_mem_used = 0
                    sys_gpu_mem_free = 0
                    sys_gpu_mem_total = 0
                    sys_gpu_power_w = 0
                    sys_gpu_clock_mhz = 0
                    active_gpu_count = 0

                    # Per-process accumulators
                    gpu_proc_mem_used = 0
                    gpu_proc_sm_util = 0
                    gpu_proc_mem_util = 0

                    for handle in gpu_handles:
                        try:
                            util = pynvml.nvmlDeviceGetUtilizationRates(handle)
                            mem = pynvml.nvmlDeviceGetMemoryInfo(handle)
                            sys_gpu_util_sum += util.gpu
                            sys_gpu_mem_util_sum += util.memory
                            sys_gpu_mem_used += mem.used
                            sys_gpu_mem_free += mem.free
                            sys_gpu_mem_total += mem.total
                            active_gpu_count += 1
                            try:
                                sys_gpu_power_w += pynvml.nvmlDeviceGetPowerUsage(handle) / 1000.0
                            except pynvml.NVMLError:
                                pass
                            try:
                                sys_gpu_clock_mhz += pynvml.nvmlDeviceGetClockInfo(handle, pynvml.NVML_CLOCK_GRAPHICS)
                            except pynvml.NVMLError:
                                pass

                            # Per-process GPU metrics — aggregate across all monitored PIDs+children
                            if not system_only and pid_set:
                                try:
                                    compute_procs = pynvml.nvmlDeviceGetComputeRunningProcesses(handle)
                                    graphics_procs = pynvml.nvmlDeviceGetGraphicsRunningProcesses(handle)
                                    all_gpu_procs = {p.pid: p.usedGpuMemory for p in compute_procs + graphics_procs}

                                    # timeStamp=0 returns all samples since last query
                                    try:
                                        proc_util_list = pynvml.nvmlDeviceGetProcessUtilization(handle, 0)
                                        proc_util_map = {p.pid: p for p in proc_util_list}
                                    except pynvml.NVMLError:
                                        proc_util_map = {}

                                    for pid in pid_set:
                                        if pid in all_gpu_procs:
                                            gpu_proc_mem_used += all_gpu_procs[pid]
                                        if pid in proc_util_map:
                                            p_util = proc_util_map[pid]
                                            gpu_proc_sm_util += getattr(p_util, 'smUtil', 0)
                                            gpu_proc_mem_util += getattr(p_util, 'memUtil', 0)
                                except pynvml.NVMLError as e:
                                    print(f"GPU process error: {e}")

                        except pynvml.NVMLError as e:
                            print(f"GPU sample error: {e}")

                    # Percentages averaged across GPUs; absolutes summed
                    n = max(active_gpu_count, 1)
                    metrics["sys_gpu"].append({
                        'gpu_util_percent': sys_gpu_util_sum / n,
                        'mem_util_percent': sys_gpu_mem_util_sum / n,
                        'mem_used': sys_gpu_mem_used,
                        'mem_free': sys_gpu_mem_free,
                        'mem_total': sys_gpu_mem_total,
                        'power_w': sys_gpu_power_w,
                        'clock_mhz': sys_gpu_clock_mhz / n,
                    })
                    if not system_only and pid_set:
                        metrics["gpu_process"].append({
                            'mem_used': gpu_proc_mem_used,
                            'sm_util': gpu_proc_sm_util / n,
                            'mem_util': gpu_proc_mem_util / n,
                        })

            except psutil.NoSuchProcess:
                # The process might end while we are measuring resources
                print('No such process')
            except psutil.AccessDenied:
                print('Access Denied ... Printing once is OK')
            # except Exception as e: # TODO: Catch general exceptions
            #     pass

            if permanent_container_losses:
                self.shared_process_dict["exit_status"] = -1
                self.shared_process_dict["terminated"] = False
                self.shared_process_dict["std_out"] = None
                self.shared_process_dict["err_out"] = (
                    "Target monitoring stopped because selected container(s) "
                    "cannot recover: " + ", ".join(permanent_container_losses)
                )
                break

            time.sleep(self.interval)

            # Periodic export (triggered if save_to_file or AMQP streaming is enabled)
            if (self.save_to_file or self.streaming_mode) and time.time() - last_data_exportation >= self.update_interval:
                if self.save_to_file:
                    self._export_live_csv(metrics)
                if self.streaming_mode:
                    connection, channel = self._send_metrics_to_AMQP(connection, channel, metrics, amqp_buffer)
                metrics = self._init_metrics(
                    system_only=system_only,
                    include_container_metrics=include_container_metrics,
                    individual_container_keys=individual_container_keys,
                )
                last_data_exportation = time.time()

        if not (self.save_to_file or self.streaming_mode):
            for key in metrics:
                self.shared_process_dict[key] = metrics[key]
        elif metrics["sample_milliseconds"]:
            if self.save_to_file:
                self._export_live_csv(metrics)
            if self.streaming_mode:
                connection, channel = self._send_metrics_to_AMQP(connection, channel, metrics, amqp_buffer)

        if self.streaming_mode:
            if amqp_buffer:
                connection, channel = self._send_metrics_to_AMQP(connection, channel, {}, amqp_buffer)
            if connection is not None:
                try:
                    connection.close()
                    print("[SecBench] AMQP connection closed successfully.")
                except Exception as e:
                    print("[SecBench] Failed to close AMQP connection:", e)


        self.shared_process_dict["cpu_count"] = psutil.cpu_count()

        if self.gpu_available:
            try:
                pynvml.nvmlShutdown()
            except pynvml.NVMLError:
                pass

        return

    def collect_network_usage(self):
        '''' Placeholder: Collects the network usage of the target process '''
        pass  # pylint: disable=unnecessary-pass

    def plot_statistics(self):
        """
        Plot performance statistics and metrics for a monitored process.

        Creates visualizations for CPU usage, memory usage, and I/O statistics.
        Prints basic metrics like duration, average CPU usage, max memory usage
        and total I/O bytes.

        Returns:
            None. Displays plots using matplotlib.
        """

        exit_status = self.shared_process_dict['exit_status']
        terminated = self.shared_process_dict['terminated']
        outdata = self.shared_process_dict['std_out']
        errdata = self.shared_process_dict['err_out']
        execution_start = self.shared_process_dict['execution_start']
        execution_end = self.shared_process_dict['execution_end']
        timestamps_ms = self.shared_process_dict['sample_milliseconds']
        cpu_percentages = self.shared_process_dict['cpu_percentages']
        memory_values = self.shared_process_dict['memory_values']
        io_values = self.shared_process_dict['io_values']

        # TODO: Get the data from get statistics full and dont recalculate them here.
        statistics = self.get_statistics_full()

        print('\n\nTarget process info:')
        print('Exit status:', exit_status)
        print(f'Stdout: \n{outdata}')
        print(f'Stderr: \n{errdata}')

        if exit_status != 0:
            if terminated:
                print(
                    'Target process execution terminated, '
                    f'because it exceeded the timeout limit: {self.process_timeout}s'
                )
            else:
                print('Target process execution failed')
            return

        timestamps_s = [k/1000 for k in timestamps_ms]
        cpu_percentages_norm = [k/psutil.cpu_count() for k in cpu_percentages]
        memory_values_rss_mb = [k['rss']/(1024*1024) for k in memory_values]
        memory_values_uss_mb = [k['uss']/(1024*1024) for k in memory_values]
        io_values_final_mb = {key: value / (1024*1024) for key, value in io_values[-1].items()}

        # Print metrics
        print('\nMetrics:')
        print(f'Process duration: {(execution_end - execution_start)/1000} s')
        print(f'Average CPU usage: {np.mean(cpu_percentages_norm)}%')
        print(f'Max RSS memory usage: {np.max(memory_values_rss_mb)} MB')
        print(f'Max USS memory usage: {np.max(memory_values_uss_mb)} MB')
        print(f"Total bytes read: {io_values_final_mb['read_chars']} MB")
        print(f"Total bytes write: {io_values_final_mb['write_chars']} MB")
        print(f"Disk bytes read: {io_values_final_mb['read_bytes']} MB")
        print(f"Disk bytes write: {io_values_final_mb['write_bytes']} MB")

        legend_properties = {'weight':'bold'}

        # Plot CPU percentages
        plt.figure()
        plt.plot(timestamps_s, cpu_percentages_norm, color='#8da0cb', linestyle='-',
             marker=None, linewidth=2, label='Timeseries')
        plt.plot(timestamps_s, moving_average(cpu_percentages_norm, math.ceil(len(timestamps_s)/20)),
             color='#fc8d62', linestyle='-', marker=None, linewidth=2, label='Moving Average')
        plt.axhline(y=np.mean(cpu_percentages_norm), color='#66c2a5', linestyle='--',
                marker=None, linewidth=2, label=f'Average = {np.mean(cpu_percentages_norm):.2f}')
        plt.ylim(0, 100)
        plt.ylabel("CPU usage (percent %)", weight='bold', fontsize=14)
        plt.xlabel("Time (s)", weight='bold', fontsize=14)
        plt.title("CPU usage", weight='bold', fontsize=20)
        plt.legend(prop=legend_properties)
        plt.grid(True)
        # plt.show()

        # Plot Memory usage
        plt.figure()
        plt.plot(timestamps_s, memory_values_rss_mb, marker='None', linestyle='-',
             label='RSS memory', linewidth=2, color='#8da0cb')
        plt.plot(timestamps_s, statistics['timeseries']['memory_values_rss_mb_moving_avg'],
             color='#fc8d62', linestyle='-', marker=None, linewidth=2, label='RSS Moving Average')
        plt.plot(timestamps_s, memory_values_uss_mb, marker='None', linestyle='-',
             label='USS memory', linewidth=2, color='#66c2a5')
        plt.plot(timestamps_s, statistics['timeseries']['memory_values_uss_mb_moving_avg'],
             color='#dc3545', linestyle='-', marker=None, linewidth=2, label='USS Moving Average')
        plt.axhline(y=np.mean(memory_values_rss_mb), linestyle='--',
                label=f'Average = {np.mean(memory_values_rss_mb):.2f}', color='#851c22')
        plt.axhline(y=np.mean(memory_values_uss_mb), linestyle='--',
                label=f'Average = {np.mean(memory_values_uss_mb):.2f}', color='#e9967a')
        plt.xlabel("Time (s)", weight='bold', fontsize=14)
        plt.ylabel("Memory usage (MB)", weight='bold', fontsize=14)
        plt.title("Memory usage", weight='bold', fontsize=20)
        plt.legend(prop=legend_properties)
        plt.grid(True)
        # plt.show()

        # Plot I/O Counters usage
        _, ax1 = plt.subplots()

        ax1.plot(timestamps_s, [k['read_bytes']/(1024*1024) for k in io_values],
             marker='None', linestyle='-', label='Disk read bytes',
             linewidth=2, color='#ef5675')
        ax1.plot(timestamps_s, [k['write_bytes']/(1024*1024) for k in io_values],
             marker='None', linestyle='-', label='Disk write bytes',
             linewidth=2, color='#ffa600')
        ax1.set_ylabel("Disk Read/Write (MB)", color='#ffa600', weight='bold', fontsize=14)
        ax1.tick_params(axis='y', labelcolor='#ffa600')

        ax2 = ax1.twinx()
        ax2.plot(timestamps_s, [k['read_chars']/(1024*1024) for k in io_values],
             marker='None', linestyle='-', label='Total read bytes',
             linewidth=2, color='#003f5c')
        ax2.plot(timestamps_s, [k['write_chars']/(1024*1024) for k in io_values],
             marker='None', linestyle='-', label='Total write bytes',
             linewidth=2, color='#7a5195')
        ax2.set_ylabel("Total Read/Write (MB)", color='#003f5c', weight='bold', fontsize=14)
        ax2.tick_params(axis='y', labelcolor='#003f5c')

        lines, labels = ax1.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()

        ax1.set_xlabel("Time (s)", weight='bold', fontsize=14)
        plt.title("I/O Statistics (cumulative)", weight='bold', fontsize=20)
        plt.grid(True)
        plt.legend(lines + lines2, labels + labels2, loc='upper left', prop=legend_properties)
        # plt.show()

        # Plot I/O moving averages
        _, ax1 = plt.subplots()

        ax1.plot(timestamps_s, statistics['timeseries']['disk_read_mb_moving_avg'],
             marker='None', linestyle='-', label='Disk read bytes', linewidth=2, color='#ef5675')
        ax1.plot(timestamps_s, statistics['timeseries']['disk_write_mb_moving_avg'],
             marker='None', linestyle='-', label='Disk write bytes', linewidth=2, color='#ffa600')
        ax1.set_ylabel("Disk Read/Write (MB)", color='#ffa600', weight='bold', fontsize=14)
        ax1.tick_params(axis='y', labelcolor='#ffa600')

        ax2 = ax1.twinx()
        ax2.plot(timestamps_s, statistics['timeseries']['total_read_mb_moving_avg'],
             marker='None', linestyle='-', label='Total read bytes', linewidth=2, color='#003f5c')
        ax2.plot(timestamps_s, statistics['timeseries']['total_write_mb_moving_avg'],
             marker='None', linestyle='-', label='Total write bytes', linewidth=2, color='#7a5195')
        ax2.set_ylabel("Total Read/Write (MB)", color='#003f5c', weight='bold', fontsize=14)
        ax2.tick_params(axis='y', labelcolor='#003f5c')

        lines, labels = ax1.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()

        ax1.set_xlabel("Time (s)", weight='bold', fontsize=14)
        plt.title("I/O Statistics (moving average)", weight='bold', fontsize=20)
        plt.grid(True)
        plt.legend(lines + lines2, labels + labels2, loc='upper left', prop=legend_properties)
        plt.show()

    def get_statistics_full(self) -> dict:
        """
        Returns an object with the results data and their aggregations.

        ...

        Returns
        ----------
        - statistics : dict : A dictionary containing processed data categorized into
          three sub-dictionaries:
            - raw : dict : A dictionary containing the raw data generated by the analyzer.
            - timeseries : dict : A dictionary containing metrics and timeseries of the data.
            - numericals : dict : A dictionary containing numerical metrics of the data.
        '''

        """

        statistics = {
            'raw': self.get_raw_results(),
            'timeseries': {
                'timestamps_s': [],
                'cpu_percentages_norm': [],
                'cpu_percentages_moving_avg': [],
                'memory_values_rss_mb': [],
                'memory_values_rss_mb_moving_avg': [],
                'memory_values_uss_mb': [],
                'memory_values_uss_mb_moving_avg': [],
                'disk_read_mb': [],
                'disk_read_mb_moving_avg': [],
                'disk_write_mb': [],
                'disk_write_mb_moving_avg': [],
                'total_read_mb': [],
                'total_read_mb_moving_avg': [],
                'total_write_mb': [],
                'total_write_mb_moving_avg': []
            },
            'numericals': {
                'execution_time': 0,
                'cpu_avg': 0,
                'memory_max_rss_mb': 0,
                'memory_max_uss_mb': 0,
                'disk_read_mb': 0,
                'disk_write_mb': 0,
                'total_read_mb': 0,
                'total_write_mb': 0,
            },
            'metadata': self.get_metadata()
        }

        execution_start = self.shared_process_dict['execution_start']
        execution_end = self.shared_process_dict['execution_end']
        timestamps_ms = self.shared_process_dict['sample_milliseconds']
        cpu_percentages = self.shared_process_dict['cpu_percentages']
        memory_values = self.shared_process_dict['memory_values']
        io_values = self.shared_process_dict['io_values']

        # Timeseries
        statistics['timeseries']['timestamps_s'] = [k/1000 for k in timestamps_ms]
        statistics['timeseries']['cpu_percentages_norm'] = [k/psutil.cpu_count() for k in cpu_percentages]
        statistics['timeseries']['memory_values_rss_mb'] = [k['rss']/(1024*1024) for k in memory_values]
        statistics['timeseries']['memory_values_uss_mb'] = [k['uss']/(1024*1024) for k in memory_values]
        statistics['timeseries']['disk_read_mb'] = [k['read_bytes']/(1024*1024) for k in io_values]
        statistics['timeseries']['disk_write_mb'] = [k['write_bytes']/(1024*1024) for k in io_values]
        statistics['timeseries']['total_read_mb'] = [k['read_chars']/(1024*1024) for k in io_values]
        statistics['timeseries']['total_write_mb'] = [k['write_chars']/(1024*1024) for k in io_values]

        window_size = math.ceil(len(statistics['timeseries']['timestamps_s'])/20)
        statistics['timeseries']['cpu_percentages_moving_avg'] = moving_average(
            statistics['timeseries']['cpu_percentages_norm'], window_size)
        statistics['timeseries']['memory_values_rss_mb_moving_avg'] = moving_average(
            statistics['timeseries']['memory_values_rss_mb'], window_size)
        statistics['timeseries']['memory_values_uss_mb_moving_avg'] = moving_average(
            statistics['timeseries']['memory_values_uss_mb'], window_size)
        statistics['timeseries']['disk_read_mb_moving_avg'] = moving_average(
            statistics['timeseries']['disk_read_mb'], window_size)
        statistics['timeseries']['disk_write_mb_moving_avg'] = moving_average(
            statistics['timeseries']['disk_write_mb'], window_size)
        statistics['timeseries']['total_read_mb_moving_avg'] = moving_average(
            statistics['timeseries']['total_read_mb'], window_size)
        statistics['timeseries']['total_write_mb_moving_avg'] = moving_average(
            statistics['timeseries']['total_write_mb'], window_size)

        # Numericals
        io_values_temp = {key: value / (1024*1024) for key, value in io_values[-1].items()}

        statistics['numericals']['execution_time'] = (execution_end - execution_start)/1000
        statistics['numericals']['cpu_avg'] = np.mean(statistics['timeseries']['cpu_percentages_norm'])
        statistics['numericals']['memory_max_rss_mb'] = np.max(statistics['timeseries']['memory_values_rss_mb'])
        statistics['numericals']['memory_max_uss_mb'] = np.max(statistics['timeseries']['memory_values_uss_mb'])
        statistics['numericals']['total_read_mb'] = io_values_temp['read_chars']
        statistics['numericals']['total_write_mb'] = io_values_temp['write_chars']
        statistics['numericals']['disk_read_mb'] = io_values_temp['read_bytes']
        statistics['numericals']['disk_write_mb'] = io_values_temp['write_bytes']

        self._add_target_statistics(statistics)
        return statistics

    def get_statistics_basic(self, with_raw = False) -> dict:
        """
        Returns an object with the results' basic data.

        ...

        Returns
        ----------
        - statistics : dict : A dictionary containing processed data categorized into
          two sub-dictionaries:
            - timeseries : dict : A dictionary containing timeseries of the data.
            - numericals : dict : A dictionary containing numerical metrics of the data.
        """

        statistics = {
            'timeseries': {
                'timestamps_s': [],
                'cpu_percentages_norm': [],
                'memory_values_rss_mb': [],
                'memory_values_uss_mb': [],
            },
            'numericals': {
                'execution_time': 0,
                'cpu_avg': 0,
                'memory_max_rss_mb': 0,
                'memory_max_uss_mb': 0,
                'disk_read_mb': 0,
                'disk_write_mb': 0,
                'total_read_mb': 0,
                'total_write_mb': 0,
            },
            'metadata': self.get_metadata()
        }

        # WARNING: 'raw' field, should only be for data gathering
        # information served in 'raw' should NOT be used in the frontend
        if with_raw:
            statistics['raw'] = self.get_raw_results()

        execution_start = self.shared_process_dict['execution_start']
        execution_end = self.shared_process_dict['execution_end']
        timestamps_ms = self.shared_process_dict['sample_milliseconds']
        cpu_percentages = self.shared_process_dict['cpu_percentages']
        memory_values = self.shared_process_dict['memory_values']
        io_values = self.shared_process_dict['io_values']

        # Timeseries
        statistics['timeseries']['timestamps_s'] = [k/1000 for k in timestamps_ms]
        statistics['timeseries']['cpu_percentages_norm'] = [k/psutil.cpu_count() for k in cpu_percentages]
        statistics['timeseries']['memory_values_rss_mb'] = [k['rss']/(1024*1024) for k in memory_values]
        statistics['timeseries']['memory_values_uss_mb'] = [k['uss']/(1024*1024) for k in memory_values]

        # Numericals
        statistics['numericals']['execution_time'] = (execution_end - execution_start)/1000

        if not io_values or len(io_values) == 0:
            statistics['numericals']['cpu_avg'] = 0
            statistics['numericals']['memory_max_rss_mb'] = 0
            statistics['numericals']['memory_max_uss_mb'] = 0
            statistics['numericals']['total_read_mb'] = 0
            statistics['numericals']['total_write_mb'] = 0
            statistics['numericals']['disk_read_mb'] = 0
            statistics['numericals']['disk_write_mb'] = 0
        else:
            io_values_temp = {key: value / (1024*1024) for key, value in io_values[-1].items()}
            statistics['numericals']['cpu_avg'] = np.mean(statistics['timeseries']['cpu_percentages_norm'])
            statistics['numericals']['memory_max_rss_mb'] = np.max(statistics['timeseries']['memory_values_rss_mb'])
            statistics['numericals']['memory_max_uss_mb'] = np.max(statistics['timeseries']['memory_values_uss_mb'])
            statistics['numericals']['total_read_mb'] = io_values_temp['read_chars']
            statistics['numericals']['total_write_mb'] = io_values_temp['write_chars']
            statistics['numericals']['disk_read_mb'] = io_values_temp['read_bytes']
            statistics['numericals']['disk_write_mb'] = io_values_temp['write_bytes']

        self._add_target_statistics(statistics)
        return statistics

    def _add_target_statistics(self, statistics):
        """Add container and aggregate target series when they were collected."""
        container_samples = list(self.shared_process_dict.get("container_metrics", []))
        aggregate_samples = list(self.shared_process_dict.get("aggregated_metrics", []))

        for key, samples in self.shared_process_dict.items():
            if not re.fullmatch(r"container_.+_metrics", key):
                continue
            samples = list(samples)
            if samples:
                statistics["timeseries"][key] = samples

        if container_samples:
            statistics["timeseries"]["container_metrics"] = container_samples
            statistics["numericals"]["container_cpu_avg"] = float(np.mean([
                sample["cpu_percent"] for sample in container_samples
            ]))
            statistics["numericals"]["container_memory_max_current_mb"] = float(np.max([
                sample["memory_current"] / (1024 * 1024) for sample in container_samples
            ]))

        if aggregate_samples:
            statistics["timeseries"]["aggregated_metrics"] = aggregate_samples
            statistics["numericals"]["aggregated_cpu_avg"] = float(np.mean([
                sample["cpu_percent"] for sample in aggregate_samples
            ]))
            statistics["numericals"]["aggregated_memory_max_total_estimate_mb"] = float(np.max([
                sample["memory_total_estimate"] / (1024 * 1024)
                for sample in aggregate_samples
            ]))

    def _target_process_exited(self):
        try:
            return self.shared_process_dict['exit_status'] is not None
        except (EOFError, ConnectionError):
            # The main process and its Manager are gone (e.g. a second Ctrl+C):
            # stop sampling so the collector can still save what it has.
            return True

    def _setup_secbench(self):
        ''' Setup the SecBench environment '''

        print('Setting up the SecBench environment')
        if self.analysis_id is None:
            self._configure_analysis()
        if self.streaming_mode and os.environ.get('AMQP_URL'):
            self.queue_name = self._amqp_queue_name()
            self._amqp_queue_arguments()
        os.makedirs(self.results_folder_path, exist_ok=True)

    def _read_io(self, p):
        """
        Reads I/O statistics for a given process.

        Attempts to use psutil's io_counters() first, then falls back to
        reading /proc/{pid}/io on Linux systems if that fails.

        Parameters
        ----------
        p : psutil.Process
            The target process

        Returns
        -------
        tuple
            Contains (read_chars, write_chars, read_bytes, write_bytes,
            read_count, write_count)
        """

        try:
            io_counters = call_attr_safe(p, 'io_counters')
            return {
                'read_chars': getattr(io_counters, 'read_chars'),
                'write_chars': getattr(io_counters, 'write_chars'),
                'read_bytes': getattr(io_counters, 'read_bytes'),
                'write_bytes': getattr(io_counters, 'write_bytes'),
                'read_count': getattr(io_counters, 'read_count'),
                'write_count': getattr(io_counters, 'write_count')
                }
        except Exception: # pylint: disable=broad-except
            try:
                with open(f'/proc/{p.pid}/io', 'rb') as f:
                    io_data = f.read().decode().strip().split('\n')
                    io_dict = dict(line.split(': ') for line in io_data)
                    return {
                        'read_chars': int(io_dict.get('char', 0)), # gVisor has char instead of rchar
                        'write_chars': int(io_dict.get('wchar', 0)),
                        'read_bytes': int(io_dict.get('read_bytes', 0)),
                        'write_bytes': int(io_dict.get('write_bytes', 0)),
                        'read_count': int(io_dict.get('syscr', 0)),
                        'write_count': int(io_dict.get('syscw', 0))
                    }
            except Exception: # pylint: disable=broad-except
                return {
                    'read_chars': 0, 'write_chars': 0, 'read_bytes': 0,
                    'write_bytes': 0, 'read_count': 0, 'write_count': 0
                }

    def get_raw_results(self):
        """
        Extract and convert raw monitoring data from shared process dictionary.

        Converts deque objects to lists for JSON serialization while preserving
        all collected performance metrics and process information.

        Returns:
            dict: Raw monitoring data with all metrics as serializable lists
        """
        results = dict(self.shared_process_dict.copy())
        results["sample_milliseconds"] = list(results["sample_milliseconds"])
        results["cpu_percentages"] = list(results["cpu_percentages"])
        results["memory_values"] = list(results["memory_values"])
        results["io_values"] = list(results["io_values"])
        results["cpu_times"] = list(results.get("cpu_times", []))
        results["ctx_switches"] = list(results.get("ctx_switches", []))
        results["num_threads"] = list(results.get("num_threads", []))
        results["num_fds"] = list(results.get("num_fds", []))
        results["nice"] = list(results.get("nice", []))
        results["status"] = list(results.get("status", []))
        results["ionice"] = list(results.get("ionice", []))
        results["gids"] = list(results.get("gids", []))
        results["uids"] = list(results.get("uids", []))
        results["ppid"] = list(results.get("ppid", []))
        results["name"] = list(results.get("name", []))
        results["cpu_num"] = list(results.get("cpu_num", []))
        results["create_time"] = list(results.get("create_time", []))
        results["terminal"] = list(results.get("terminal", []))
        results["username"] = list(results.get("username", []))
        if "container_metrics" in results:
            results["container_metrics"] = list(results["container_metrics"])
        if "aggregated_metrics" in results:
            results["aggregated_metrics"] = list(results["aggregated_metrics"])
        for key in list(results):
            if re.fullmatch(r"container_.+_metrics", key):
                results[key] = list(results[key])

        # System-wide metrics
        results["sys_cpu_times"] = list(results.get("sys_cpu_times", []))
        results["sys_cpu_percent"] = list(results.get("sys_cpu_percent", []))
        results["sys_cpu_times_percent"] = list(results.get("sys_cpu_times_percent", []))
        results["sys_cpu_stats"] = list(results.get("sys_cpu_stats", []))
        results["sys_cpu_freq"] = list(results.get("sys_cpu_freq", []))
        results["sys_virtual_memory"] = list(results.get("sys_virtual_memory", []))
        results["sys_swap_memory"] = list(results.get("sys_swap_memory", []))
        results["sys_disk_io_counters"] = list(results.get("sys_disk_io_counters", []))
        results["sys_net_io_counters"] = list(results.get("sys_net_io_counters", []))
        if self.gpu_available:
            results["sys_gpu"] = list(results.get("sys_gpu", []))
            results["gpu_process"] = list(results.get("gpu_process", []))

        return results

    def get_metadata(self):
        """
        Retrieves a copy of the shared process dictionary with specific entries removed.
        This method creates a copy of the `shared_process_dict` and removes the entries
        for "sample_milliseconds", "cpu_percentages", "memory_values", and "io_values".
        The resulting dictionary is returned.
        Returns:
            dict: A copy of the shared process dictionary with specific entries removed.
        """

        keys = ["target_process_pid", "execution_start", "execution_end", "exit_status",
                "std_out", "err_out", "terminated", "skip_benchmarking"]

        metadata_dict = {key: self.shared_process_dict[key] for key in keys}
        return metadata_dict

    def _export_metadata_json(self):
        """Write execution metadata for the current host-launched workload."""
        metadata_path = os.path.join(
            self.results_folder_path,
            f"metadata-{self.analysis_id}.json",
        )
        os.makedirs(self.results_folder_path, exist_ok=True)
        with open(metadata_path, "w", encoding="utf-8") as metadata_file:
            json.dump(self.get_metadata(), metadata_file, indent=4)

    def _export_live_csv(self, metrics):
        """
        Export monitoring data to a CSV file.

        Takes a metrics dict (same structure as shared_process_dict, with deque/list values)
        and appends the data as flat CSV rows to the current run's
        ``results-<analysis_id>/live_metrics-<analysis_id>.csv`` file.
        If the CSV file does not exist, it is created with a header row.

        Keys are discovered dynamically from the metrics dict.
        Dict-type elements are flattened into individual columns (e.g., memory_values_rss).
        List/dict-type non-scalar elements are serialized as JSON strings.

        Args:
            metrics (dict): Dict of {key: deque/list} pairs with the monitoring data to write.
        """
        if self.analysis_id is None:
            self._configure_analysis()
        csv_path = os.path.join(
            self.results_folder_path,
            f'live_metrics-{self.analysis_id}.csv',
        )
        os.makedirs(self.results_folder_path, exist_ok=True)

        # Use sample_milliseconds to determine row count
        samples = list(metrics.get("sample_milliseconds", []))
        if not samples:
            return  # No new data

        num_rows = len(samples)
        metric_keys = list(metrics.keys())

        # Build snapshot as lists from the metrics
        snapshot = {key: list(metrics[key]) for key in metric_keys}

        # Classify each key by inspecting the first element:
        #   - dict element  → flatten into key_subkey columns
        #   - scalar (int/float/str) → single column
        #   - list/other    → single column, serialized as JSON
        header = []
        column_specs = []  # list of (key, type, sub_keys_or_None)

        for key in metric_keys:
            data = snapshot[key]
            if not data:
                header.append(key)
                column_specs.append((key, 'scalar', None))
                continue

            first = data[0]
            if isinstance(first, dict):
                sub_keys = list(first.keys())
                for sk in sub_keys:
                    header.append(f'{key}_{sk}')
                column_specs.append((key, 'dict', sub_keys))
            elif isinstance(first, (int, float, str)):
                header.append(key)
                column_specs.append((key, 'scalar', None))
            else:
                # list or other complex type → JSON
                header.append(key)
                column_specs.append((key, 'json', None))

        # Write header only if file does not exist yet
        write_header = not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0

        with open(csv_path, 'a', newline='') as f:
            writer = csv.writer(f)
            if write_header:
                writer.writerow(header)

            for i in range(num_rows):
                row = []
                for key, col_type, sub_keys in column_specs:
                    data = snapshot[key]
                    if i >= len(data):
                        if col_type == 'dict':
                            row.extend(['' for _ in sub_keys])
                        else:
                            row.append('')
                    elif col_type == 'dict':
                        val = data[i]
                        row.extend([val.get(sk, '') for sk in sub_keys])
                    elif col_type == 'scalar':
                        row.append(data[i])
                    else:  # json
                        row.append(json.dumps(data[i]))
                writer.writerow(row)

    def load_metrics_from_csv(self, analysis_id=None):
        """
        Reconstruct ``shared_process_dict`` from a run-qualified live CSV.

        Pass ``analysis_id`` when loading through a fresh SecBench instance.
        After a benchmark call, the instance already retains its current ID.
        """
        if analysis_id is not None:
            self._configure_analysis(analysis_id)
        elif self.analysis_id is None:
            raise ValueError(
                "analysis_id is required when no benchmark run is configured"
            )
        csv_path = os.path.join(
            self.results_folder_path,
            f'live_metrics-{self.analysis_id}.csv',
        )
        if not os.path.exists(csv_path):
            return

        with open(csv_path, 'r') as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        local_metrics = {}
        for key in self.shared_process_dict:
            if key in ["target_process_pid", "execution_start", "execution_end", "cpu_count", "exit_status", "std_out", "err_out", "terminated", "skip_benchmarking"]:
                continue
            local_metrics[key] = []

        fieldnames = reader.fieldnames or []
        for key in ("container_metrics", "aggregated_metrics"):
            if any(col.startswith(f"{key}_") for col in fieldnames):
                local_metrics[key] = []
        for col in fieldnames:
            match = re.match(r"^(container_.+_metrics)_", col)
            if match:
                local_metrics.setdefault(match.group(1), [])

        def parse_dict_columns(row, prefix, include_blanks=False):
            parsed = {}
            for col, raw_value in row.items():
                if not col.startswith(prefix):
                    continue
                sub_key = col[len(prefix):]
                if raw_value in (None, ""):
                    if include_blanks:
                        parsed[sub_key] = None
                    continue
                if raw_value == "True":
                    parsed[sub_key] = True
                elif raw_value == "False":
                    parsed[sub_key] = False
                else:
                    try:
                        parsed[sub_key] = int(raw_value) if '.' not in raw_value else float(raw_value)
                    except ValueError:
                        parsed[sub_key] = raw_value
            return parsed

        for row in rows:
            # 1. sample_milliseconds
            if 'sample_milliseconds' in row and row['sample_milliseconds']:
                local_metrics['sample_milliseconds'].append(int(row['sample_milliseconds']))

            # 2. cpu_percentages
            if 'cpu_percentages' in row and row['cpu_percentages']:
                local_metrics['cpu_percentages'].append(float(row['cpu_percentages']))

            # 3. memory_values
            mem_data = parse_dict_columns(row, 'memory_values_')
            if mem_data and 'memory_values' in local_metrics:
                local_metrics['memory_values'].append(mem_data)

            # 4. io_values
            io_data = parse_dict_columns(row, 'io_values_')
            if io_data and 'io_values' in local_metrics:
                local_metrics['io_values'].append(io_data)

            # 5. cpu_times
            cpu_times = parse_dict_columns(row, 'cpu_times_')
            if cpu_times and 'cpu_times' in local_metrics:
                local_metrics['cpu_times'].append(cpu_times)

            # 6. ctx_switches
            ctx = parse_dict_columns(row, 'ctx_switches_')
            if ctx and 'ctx_switches' in local_metrics:
                local_metrics['ctx_switches'].append(ctx)

            target_metric_keys = [
                key for key in local_metrics
                if key in ("container_metrics", "aggregated_metrics")
                or re.fullmatch(r"container_.+_metrics", key)
            ]
            for key in target_metric_keys:
                data = parse_dict_columns(
                    row,
                    f"{key}_",
                    include_blanks=bool(
                        re.fullmatch(r"container_.+_metrics", key)
                    ),
                )
                if data:
                    local_metrics[key].append(data)

            # 7. Single values
            for col in ['num_threads', 'num_fds', 'nice', 'ionice', 'status', 'gids', 'uids', 'ppid', 'name', 'cpu_num', 'create_time', 'terminal', 'username']:
                if col in row and row[col] and col in local_metrics:
                    if col in ['status', 'gids', 'uids', 'ppid', 'name', 'cpu_num', 'create_time', 'terminal', 'username', 'ionice']:
                        try:
                            val = json.loads(row[col])
                        except Exception:
                            val = row[col]
                    else:
                        try:
                            val = int(row[col]) if '.' not in row[col] else float(row[col])
                        except Exception:
                            val = row[col]
                    local_metrics[col].append(val)

        # Sync back to the manager dictionary to trigger change propagation
        for key in local_metrics:
            self.shared_process_dict[key] = local_metrics[key]

    def _connect_to_AMQP(self):
        connection = None
        try:
            self.amqp_url = os.environ.get('AMQP_URL')
            if not self.amqp_url:
                print("AMQP connection skipped: AMQP_URL environment variable not set")
                return None, None
            self.queue_name = self._amqp_queue_name()
            queue_arguments = self._amqp_queue_arguments()
            params = pika.URLParameters(self.amqp_url)
            params.heartbeat = 10
            params.blocked_connection_timeout = 5
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.queue_declare(
                queue=self.queue_name,
                durable=True,
                auto_delete=False,
                arguments=queue_arguments,
            )
            print(
                "Successfully connected to AMQP server; publishing to queue "
                f"'{self.queue_name}'"
            )
            return connection, channel
        except pika.exceptions.ChannelClosedByBroker as e:
            if connection is not None and getattr(connection, "is_open", False):
                connection.close()
            print(
                "AMQP queue declaration failed. If this experiment queue already "
                "exists with different settings, choose another analysis_id or "
                f"delete that queue explicitly. Broker response: {e}"
            )
            return None, None
        except pika.exceptions.AMQPConnectionError as e:
            print(f"Failed to connect to AMQP server: {e}")
            return None, None
        except Exception as e:
            print(f"Unexpected error during AMQP connection attempt: {e}")
            return None, None

    def _send_metrics_to_AMQP(self, connection, channel, metrics, amqp_buffer, max_buffer_size=1000):
        # Buffer current sample metrics if provided
        if metrics:
            def _to_serializable(obj):
                """Recursively convert deques to lists; leave dicts and other types intact."""
                if isinstance(obj, deque):
                    return [_to_serializable(i) for i in obj]
                if isinstance(obj, dict):
                    return {k: _to_serializable(v) for k, v in obj.items()}
                if isinstance(obj, list):
                    return [_to_serializable(i) for i in obj]
                return obj

            serialized_metrics = json.dumps(_to_serializable(metrics))
            amqp_buffer.append(serialized_metrics)

        # Enforce max buffer size to prevent memory leaks during long outages
        if len(amqp_buffer) > max_buffer_size:
            overflow = len(amqp_buffer) - max_buffer_size
            del amqp_buffer[:overflow]
            print(f"AMQP buffer limit reached ({max_buffer_size}). Dropped {overflow} oldest sample(s).")

        # Auto-reconnect if connection/channel handle is missing or closed
        if connection is None or channel is None or getattr(connection, "is_closed", True) or getattr(channel, "is_closed", True):
            connection, channel = self._connect_to_AMQP()

        # If connected, publish cached metric chunks in FIFO order
        if connection and channel and getattr(channel, "is_open", False):
            try:
                # RabbitMQ publishing alone does not renew a queue-expiration
                # lease. Redeclaring immediately before a batch keeps an active
                # experiment queue alive without adding work to each sample.
                channel.queue_declare(
                    queue=self.queue_name,
                    durable=True,
                    auto_delete=False,
                    arguments=self._amqp_queue_arguments(),
                )
                while amqp_buffer:
                    item = amqp_buffer[0]
                    channel.basic_publish(
                        exchange='',
                        routing_key=self.queue_name,
                        body=item,
                        properties=pika.BasicProperties(delivery_mode=2)
                    )
                    amqp_buffer.pop(0)  # Pop from buffer only after successful publish
            except Exception as e:
                print(f"AMQP publish failed ({len(amqp_buffer)} metric chunk(s) cached in buffer): {e}")
                try:
                    if connection and getattr(connection, "is_open", False):
                        connection.close()
                except Exception:
                    pass
                connection, channel = None, None

        return connection, channel


    def load_docker_results(self, results_folder_path, analysis_id):
        """
        Load Docker benchmark results from JSON files.

        Args:
            results_folder_path (str): Path to the folder containing the result files.
            analysis_id (str): Unique identifier for the analysis.

        Returns:
            tuple: (success (bool), statistics (dict), metadata (dict))
        """

        success = False

        try:
            with open(os.path.join(results_folder_path, f'statistics-{analysis_id}.json'), 'r') as f:
                statistics = json.load(f)
            with open(os.path.join(results_folder_path, f'metadata-{analysis_id}.json'), 'r') as f:
                metadata = json.load(f)

            success = True
            return success, statistics, metadata
        except Exception:
            return success, {}, {}

def main() -> None:
    """
    Main function to run the SecBench in Docker mode.

    This function serves as the entry point for SecBench when executed in Docker.
    It initializes and executes either a managed script or an arbitrary command. Finally,
    it saves the statistics-<analysis_id>.json and metadata-<analysis_id>.json files
    in the specified results folder.

    Environment Variables Required:
    - BENCHMARK_MODE: Either "script" or "command". Defaults to "script" for
        compatibility with older generated script images.
    - BENCHMARK_COMMAND: The command to run when BENCHMARK_MODE is "command".
    - ANALYSIS_ID: A unique identifier for the analysis.
    - EXPERIMENT_WORKDIR: The relative (to Dockerfile WORKDIR) working directory path for
        the experiment, i.e., the execution folder (e.g. ./code_runner/).
    - REQUIREMENTS_FILE: The path to the requirements file for the experiment,
        relative to the working directory.
    - EXPERIMENT_FILE: The path to the experiment file to be benchmarked,
        relative to the working directory.
    - RESULTS_FOLDER: The folder where the results, statistics, and metadata will be saved,
        relative to the working directory.
    Optional streaming variables:
    - AMQP_URL: RabbitMQ connection URL.
    - QUEUE_EXPIRATION_MINUTES: Positive queue inactivity period; defaults to 50.
      The queue name is derived from ANALYSIS_ID.
    """

    BENCHMARK_MODE = os.getenv('BENCHMARK_MODE', 'script')
    BENCHMARK_COMMAND = os.getenv('BENCHMARK_COMMAND')
    ANALYSIS_ID = os.getenv('ANALYSIS_ID')
    EXPERIMENT_WORKDIR = os.getenv('EXPERIMENT_WORKDIR')
    REQUIREMENTS_FILE = os.getenv('REQUIREMENTS_FILE')
    EXPERIMENT_FILE = os.getenv('EXPERIMENT_FILE')
    RESULTS_FOLDER = os.getenv('RESULTS_FOLDER')
    LANGUAGE = os.getenv('LANGUAGE')
    PROCESS_TIMEOUT = int(os.getenv('PROCESS_TIMEOUT'))
    PROCESS_WARNING_TIMEOUT = int(os.getenv('PROCESS_WARNING_TIMEOUT'))
    SAVE_TO_FILE = os.getenv('SAVE_TO_FILE', '1') == '1'

    bm = SecBench(
        interval=0.1,
        cwd=EXPERIMENT_WORKDIR,
        ishost=False,
        process_timeout=PROCESS_TIMEOUT,
        process_warning_timeout=PROCESS_WARNING_TIMEOUT,
        save_to_file=SAVE_TO_FILE,
        streaming_mode=os.getenv('STREAMING_MODE', '0') == '1'
    )
    if BENCHMARK_MODE == 'script':
        # Absolute paths: the inner run resolves script inputs against its cwd.
        result = bm.benchmark_script(
            LANGUAGE,
            os.path.abspath(EXPERIMENT_FILE),
            os.path.abspath(REQUIREMENTS_FILE) if REQUIREMENTS_FILE else REQUIREMENTS_FILE,
            analysis_id=ANALYSIS_ID,
        )
    elif BENCHMARK_MODE == 'command':
        if not BENCHMARK_COMMAND:
            raise ValueError(
                "BENCHMARK_COMMAND is required when BENCHMARK_MODE is 'command'"
            )
        result = bm.benchmark_command(
            BENCHMARK_COMMAND,
            analysis_id=ANALYSIS_ID,
        )
    else:
        raise ValueError(f"Unsupported BENCHMARK_MODE: {BENCHMARK_MODE}")

    # Preserve execution details even when the workload timed out or otherwise
    # failed. Statistics may require completed metric samples, but metadata does
    # not and is especially useful on unsuccessful runs.
    if SAVE_TO_FILE:
        os.makedirs(RESULTS_FOLDER, exist_ok=True)
        with open(os.path.join(RESULTS_FOLDER, f'metadata-{ANALYSIS_ID}.json'), 'w') as f:
            json.dump(bm.get_metadata(), f, indent=4)

    if result.get('exit_status') == -1:
        return
    if not SAVE_TO_FILE:
        return

    # Reconstruct metrics from the run-qualified live CSV to compute statistics
    bm.load_metrics_from_csv()

    statistics = bm.get_statistics_basic(with_raw=True)

    with open(os.path.join(RESULTS_FOLDER, f'statistics-{ANALYSIS_ID}.json'), 'w') as f:
        json.dump(statistics, f, indent=4)

if __name__ == "__main__":
    main()
