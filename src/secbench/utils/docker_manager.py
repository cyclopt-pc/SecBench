# Docker orchestration, telemetry, and result export currently share this module.
# Suppress the size warning until these responsibilities are separated.
# TODO: Extract telemetry collection and result export into dedicated modules.
# pylint: disable=line-too-long, too-many-lines
"""
Docker Container Management for Performance Benchmarking

This module provides comprehensive Docker container orchestration capabilities for the
performance analysis platform. It handles containerized execution environments
with detailed resource monitoring and metrics collection.

The module supports multiple Docker runtimes including standard Docker and gVisor for
enhanced security isolation. It manages the complete container lifecycle from image
building to execution monitoring and cleanup.

Core Capabilities:
    - Container Creation: Dynamic image building with custom Python environments
    - Resource Management: CPU and memory limit configuration and enforcement
    - Metrics Collection: Real-time performance monitoring during container execution
    - Runtime Selection: Support for standard Docker and gVisor security runtimes
    - Volume Mounting: Bidirectional data exchange between host and container
    - Error Handling: Robust exception handling for container operations

Metrics Collected:
    - CPU: Usage percentages, time breakdowns, core allocation
    - Memory: Total cgroup usage, anonymous/file memory, swap, page faults, memory limits
    - I/O: Block device read/write operations and byte transfers
    - Network: Packet transmission, bandwidth usage, error rates
    - Container: Exit codes, OOM conditions, execution metadata

The DockerManager integrates with the broader benchmarking pipeline to provide
isolated, reproducible execution environments for performance analysis while maintaining
detailed observability into resource consumption patterns.
"""
import os
import time
import threading
import queue
import csv
import json
import re
from .system_metrics import SYSTEM_METRIC_FIELDS, sample_host_metrics
try:
    import docker
except ImportError:
    docker = None

try:
    from jinja2 import Environment, FileSystemLoader
except ImportError:
    Environment, FileSystemLoader = None, None


class DockerUnavailableError(RuntimeError):
    """Raised when a caller requests a Docker-backed SecBench mode without Docker."""


class CgroupTelemetryError(RuntimeError):
    """Raised when the host cannot provide the cgroup-v2 telemetry a mode promises."""


NETWORK_COUNTER_FIELDS = (
    "rx_bytes", "tx_bytes", "rx_packets", "tx_packets",
    "rx_dropped", "tx_dropped", "rx_errors", "tx_errors",
)


def read_container_network_stats(pid):
    """Return interface counters from the network namespace of a container PID."""
    result = {}
    if not pid or pid <= 0:
        return result
    try:
        with open(f"/proc/{pid}/net/dev", encoding="utf-8") as net_file:
            for line in net_file:
                line = line.strip()
                if ":" not in line:
                    continue
                interface, values = line.split(":", 1)
                interface = interface.strip()
                if interface == "lo":
                    continue
                columns = values.split()
                if len(columns) < 12:
                    continue
                result[interface] = {
                    "rx_bytes": int(columns[0]),
                    "rx_packets": int(columns[1]),
                    "rx_errors": int(columns[2]),
                    "rx_dropped": int(columns[3]),
                    "tx_bytes": int(columns[8]),
                    "tx_packets": int(columns[9]),
                    "tx_errors": int(columns[10]),
                    "tx_dropped": int(columns[11]),
                }
    except (OSError, ValueError):
        pass
    return result


def save_csv(metrics, path, append=False, start_idx=0):
    """Save the metrics dict to a flat CSV file (one row per sample). Supports light incremental append mode."""
    os.makedirs(os.path.dirname(path), exist_ok=True)

    host_headers = []
    for metric_name, fields in SYSTEM_METRIC_FIELDS:
        if fields is None:
            host_headers.append(metric_name)
        else:
            host_headers.extend(f"{metric_name}_{field}" for field in fields)

    headers = [
        "timestamp_s", "sample_ms", *host_headers,
        "container_cpu_usage_ns", "container_cpu_user_seconds", "container_cpu_system_seconds",
        "container_system_cpu_usage_ns", "container_online_cpus", "container_cpu_percent",
        "container_memory_current", "container_memory_peak", "container_memory_limit", "container_memory_percent",
        "container_memory_file", "container_memory_anon", "container_memory_swap",
        "container_memory_active_anon", "container_memory_inactive_anon",
        "container_memory_active_file", "container_memory_inactive_file",
        "container_memory_pgfault", "container_memory_pgmajfault",
        "container_net_rx_bytes", "container_net_tx_bytes",
        "container_net_rx_packets", "container_net_tx_packets",
        "container_net_rx_dropped", "container_net_tx_dropped",
        "container_net_rx_errors", "container_net_tx_errors",
        "container_blk_read_bytes", "container_blk_write_bytes",
        "container_blk_read_ops", "container_blk_write_ops",
        "container_pids_current",
    ]

    n = len(metrics.get("timestamps_s", []))
    if n == 0 or start_idx >= n:
        return

    # Flatten io_stats: sum across all devices per sample
    io_stats = metrics.get("container_io_stats", metrics.get("io_stats", {}))
    read_b = io_stats.get("read_bytes", {})
    write_b = io_stats.get("write_bytes", {})
    read_o = io_stats.get("read_ops", {})
    write_o = io_stats.get("write_ops", {})

    def io_sum(device_values):
        return [
            sum(values[i] if i < len(values) else 0
                for values in device_values.values())
            for i in range(n)
        ]

    blk_rb = io_sum(read_b)
    blk_wb = io_sum(write_b)
    blk_ro = io_sum(read_o)
    blk_wo = io_sum(write_o)

    # Flatten network_stats: sum across all interfaces per sample
    net_stats = metrics.get("container_network_stats", metrics.get("network_stats", {}))

    def net_sum(field):
        return [sum(net_stats[iface][field][i]
                    for iface in net_stats
                    if field in net_stats[iface] and i < len(net_stats[iface][field]))
                for i in range(n)]

    net_rx_b  = net_sum("rx_bytes")
    net_tx_b  = net_sum("tx_bytes")
    net_rx_pk = net_sum("rx_packets")
    net_tx_pk = net_sum("tx_packets")
    net_rx_dr = net_sum("rx_dropped")
    net_tx_dr = net_sum("tx_dropped")
    net_rx_er = net_sum("rx_errors")
    net_tx_er = net_sum("tx_errors")

    cpu   = metrics.get("container_cpu_stats", metrics.get("cpu_stats", {}))
    mem   = metrics.get("container_memory_stats", metrics.get("memory_stats", {}))
    pids  = metrics.get("container_pids_stats", metrics.get("pids_stats", {})).get("current", [0] * n)
    sample_ms_list = metrics.get("sample_milliseconds", metrics.get("timestamps_s", []))

    def host_row(index):
        values = []
        for metric_name, fields in SYSTEM_METRIC_FIELDS:
            series = metrics.get(metric_name, [])
            sample = series[index] if index < len(series) else None
            if fields is None:
                values.append("" if sample is None else sample)
            else:
                sample = sample if isinstance(sample, dict) else {}
                values.extend(sample.get(field, "") for field in fields)
        return values

    file_mode = "a" if append else "w"
    write_header = not append or not os.path.exists(path) or os.path.getsize(path) == 0

    with open(path, file_mode, newline="") as f:
        writer = csv.writer(f)
        if write_header:
            writer.writerow(headers)
        for i in range(start_idx, n):
            writer.writerow([
                round(metrics["timestamps_s"][i], 4),
                sample_ms_list[i] if i < len(sample_ms_list) else 0,
                *host_row(i),
                cpu.get("cpu_usage", [0] * n)[i],
                cpu.get("user_seconds", [0] * n)[i], cpu.get("system_seconds", [0] * n)[i],
                cpu.get("system_cpu_usage", [0] * n)[i],
                cpu.get("online_cpus", [0] * n)[i], round(cpu.get("cpu_percent", [0] * n)[i], 4),
                mem.get("current", [0] * n)[i], mem.get("peak", [0] * n)[i],
                mem.get("limit", [0] * n)[i], round(mem.get("memory_percent", [0] * n)[i], 4),
                mem.get("file", [0] * n)[i], mem.get("anon", [0] * n)[i], mem.get("swap", [0] * n)[i],
                mem.get("active_anon", [0] * n)[i], mem.get("inactive_anon", [0] * n)[i],
                mem.get("active_file", [0] * n)[i], mem.get("inactive_file", [0] * n)[i],
                mem.get("pgfault", [0] * n)[i], mem.get("pgmajfault", [0] * n)[i],
                net_rx_b[i] if i < len(net_rx_b) else 0, net_tx_b[i] if i < len(net_tx_b) else 0,
                net_rx_pk[i] if i < len(net_rx_pk) else 0, net_tx_pk[i] if i < len(net_tx_pk) else 0,
                net_rx_dr[i] if i < len(net_rx_dr) else 0, net_tx_dr[i] if i < len(net_tx_dr) else 0,
                net_rx_er[i] if i < len(net_rx_er) else 0, net_tx_er[i] if i < len(net_tx_er) else 0,
                blk_rb[i], blk_wb[i], blk_ro[i], blk_wo[i],
                pids[i] if i < len(pids) else 0,
            ])


def save_json(metrics, path):
    """Save the full nested metrics dict to a JSON file."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(metrics, f, indent=2)


class DockerManager:

    """
    Docker container orchestration for performance benchmarking.
    
    Manages complete container lifecycle including image building, execution monitoring,
    and metrics collection. Supports standard Docker and gVisor runtimes with configurable
    resource limits and real-time performance monitoring.
    
    Attributes:
        docker_client: Docker API client for container operations
        runtime (str): Container runtime ('runc' or 'runsc' for gVisor)
        cpu_limit (int): Maximum CPU cores allocated to containers
        mem_limit (str): Maximum memory limit for containers
        analysis_id (str or None): Run identifier configured before metrics are exported
    
    Main Methods:
        create_dockerfile: Generate dynamic Dockerfiles from templates
        build_docker_image: Build container images for experiments
        run_docker_container: Execute containers with metrics collection
        collect_container_metrics: Real-time monitoring of container resources
    """

    def __init__(self, execution_environment='docker', cpu_limit=4, mem_limit='8g'):
        """
        Initialize the DockerManager.

        Args:
            execution_environment (str): The execution environment for the Docker container.
              Defaults to 'docker'. Use 'docker-gvisor' for gVisor runtime.
        """
        # Docker is optional for command, PID, and system monitoring.  Delay
        # connecting to the daemon until a Docker-backed operation is requested.
        self.docker_client = None
        self.runtime = 'runsc' if execution_environment == 'docker-gvisor' else 'runc'

        self.cpu_limit = cpu_limit
        self.mem_limit = mem_limit
        self.analysis_id = None

    def _require_docker(self):
        """Return a Docker client or raise a mode-specific, actionable error."""
        if self.docker_client is not None:
            return self.docker_client
        if docker is None:
            raise DockerUnavailableError(
                "Docker-backed monitoring requires the 'docker' Python package. "
                "Reinstall the SecBench dependencies and ensure Docker Engine is available."
            )
        try:
            self.docker_client = docker.from_env()
            self.docker_client.ping()
        except Exception as exc:  # Docker SDK exposes several transport-specific errors.
            self.docker_client = None
            raise DockerUnavailableError(
                "Docker-backed monitoring requires a reachable Docker Engine. "
                "Start Docker and confirm that the current user can run 'docker ps'."
            ) from exc
        return self.docker_client

    @staticmethod
    def _container_host_pid(container):
        """Return the host PID of a running container when Docker exposes one."""
        try:
            container.reload()
        except Exception:
            # A caller may supply a lightweight object in unit tests; attrs can
            # still contain the last inspected state.
            pass
        return int(getattr(container, "attrs", {}).get("State", {}).get("Pid", 0) or 0)

    def resolve_container_cgroup(self, container):
        """Resolve and validate a container's cgroup-v2 directory.

        Docker's cgroup path depends on the daemon, cgroup driver, and whether
        Docker is rootful or rootless.  The container init process is the source
        of truth: ``/proc/<pid>/cgroup`` gives its cgroup-v2-relative path.
        Historical Docker paths remain fallbacks for stopped containers or
        restricted proc mounts.
        """
        container_id = getattr(container, "id", str(container))
        pid = self._container_host_pid(container)
        candidates = []

        if pid > 0:
            try:
                with open(f"/proc/{pid}/cgroup", encoding="utf-8") as cgroup_file:
                    for line in cgroup_file:
                        parts = line.rstrip("\n").split(":", 2)
                        if len(parts) == 3 and parts[2]:
                            candidates.append(
                                os.path.join("/sys/fs/cgroup", parts[2].lstrip("/"))
                            )
            except OSError:
                pass

        candidates.extend([
            f"/sys/fs/cgroup/system.slice/docker-{container_id}.scope",
            f"/sys/fs/cgroup/docker/{container_id}",
            f"/sys/fs/cgroup/system.slice/docker.service/docker-{container_id}.scope",
        ])

        required_files = ("cpu.stat", "memory.current", "memory.stat", "io.stat", "pids.current")
        checked = []
        for path in dict.fromkeys(candidates):
            if not os.path.exists(path):
                continue
            missing = [name for name in required_files if not os.path.exists(os.path.join(path, name))]
            checked.append((path, missing))
            if not missing:
                return path, {
                    "status": "healthy",
                    "cgroup_path": path,
                    "container_pid": pid,
                    "missing_files": [],
                }

        attempted = ", ".join(path for path, _ in checked) or ", ".join(candidates)
        missing = sorted({name for _, names in checked for name in names})
        detail = "no cgroup-v2 directory was found" if not checked else f"missing required files: {', '.join(missing)}"
        raise CgroupTelemetryError(
            f"Cannot collect cgroup-v2 telemetry for container {container_id}: {detail}. "
            f"Attempted: {attempted}"
        )

    def _require_container_cgroup(self, container, previous_path=None):
        """Reuse a known validated cgroup path or resolve a new one."""
        if previous_path:
            required_files = ("cpu.stat", "memory.current", "memory.stat", "io.stat", "pids.current")
            missing = [name for name in required_files if not os.path.exists(os.path.join(previous_path, name))]
            if not missing:
                return previous_path, {
                    "status": "healthy",
                    "cgroup_path": previous_path,
                    "container_pid": self._container_host_pid(container),
                    "missing_files": [],
                }
            raise CgroupTelemetryError(
                f"Cannot collect cgroup-v2 telemetry for container "
                f"{getattr(container, 'id', container)}: missing required files: {', '.join(missing)}. "
                f"Cgroup path: {previous_path}"
            )
        return self.resolve_container_cgroup(container)

    def set_container_limits(self, cpu_limit, mem_limit):
        """
        Set the memory and CPU limits for the Docker container.
        """

        self.cpu_limit = cpu_limit
        self.mem_limit = mem_limit

    @staticmethod
    def _validate_secure_language_version(language, language_version):
        """Reject Python secure images that cannot install SecBench's dependencies."""
        if str(language).lower() != "python":
            return

        match = re.match(r"^(\d+)\.(\d+)(?:[.-]|$)", str(language_version))
        if match is None:
            raise ValueError(
                "Python secure execution requires an explicit Python version "
                "in the form '3.9' or '3.9-slim'."
            )

        version = tuple(int(part) for part in match.groups())
        if version < (3, 9):
            raise ValueError(
                f"Python {language_version} is not supported for secure execution; "
                "SecBench's container dependencies require Python 3.9 or newer."
            )

    def create_dockerfile(self, output_file_path, language,
                          language_version, paths=None, env_variables=None,
                          dockerfile_name='Dockerfile',
                          template_name='Dockerfile-python.j2',
                          template_variables=None):
        """
        Create a Dockerfile dynamically using a Jinja2 template.

        Args:
            output_file_path (str): The path where the generated Dockerfile will be saved.
            paths (list, optional): A list of dictionaries containing source and target paths.
                Defaults to [{"source": "secbench", "target": "."}]
            language_version (str): The language image version. Python secure
              execution requires Python 3.9 or newer.
            env_variables (dict, optional): Environment variables for the Dockerfile.
                Defaults to empty dict.
            dockerfile_name (str): Name of the Dockerfile. Defaults to 'Dockerfile'.
            template_name (str): Jinja template used to generate the Dockerfile.
            template_variables (dict, optional): Additional values required by
              a specialized template.

        Returns:
            str: The path to the created Dockerfile.
        """

        self._validate_secure_language_version(language, language_version)
        print(f'Creating Dockerfile for {language} version {language_version} ...')

        if paths is None:
            paths = [{"source": "secbench", "target": "."}]

        if env_variables is None:
            env_variables = {}
        if template_variables is None:
            template_variables = {}

        # FP because we are rendering a Dockerfile (plain text), not an HTML page. XSS is not applicable here.
        env = Environment(  # nosemgrep
            loader=FileSystemLoader(
                [
                    '.',
                    'secbench/utils/templates',
                    'utils/templates',
                    'templates',
                    os.path.join(
                        os.path.dirname(os.path.abspath(__file__)), 'templates'
                    ),
                ],
                encoding='utf-8',
            )
        )
        template = env.get_template(template_name)
        # FP because rendering into a Dockerfile cannot execute JavaScript in a browser.
        output = template.render(  # nosemgrep
            language=language,
            language_version=language_version,
            env_vars=env_variables,
            paths=paths,
            **template_variables,
        )
        dockerfile_path = os.path.join(output_file_path, dockerfile_name)
        with open(dockerfile_path, 'w') as f:
            f.write(output)

        return dockerfile_path

    def build_docker_image(self, experiment_id, dockerfile_path, context_path):
        """
        Build the Docker image using a Dockerfile.

        Args:
            experiment_id (str): The unique identifier for the experiment.
            dockerfile_path (str): The path to the Dockerfile to be used for building the image.
            context_path (str): Build-context folder; files copied into the
              image must be inside it.
        """

        print(f"Building Docker image for experiment {experiment_id} ...")

        client = self._require_docker()
        image, build_logs = client.images.build(
            path=context_path,
            dockerfile=dockerfile_path,
            tag=f'secbench-exp-{experiment_id}',
            forcerm=True,
            quiet=True
        )

        for chunk in build_logs:
            if "stream" in chunk: # Usual logs -> required as error details are stored as this logs
                log_line = chunk["stream"].strip()
                print(log_line)
            elif "errorDetail" in chunk:
                print('Error:', chunk["errorDetail"].get("message", "").strip())

        return image


    def remove_docker_image(self, image, force=True):
        """
        Remove a Docker image using the Docker client.

        Args:
            image (docker.models.images.Image): The Docker image to be removed.
        """

        self._require_docker().images.remove(image.id, force=force)



    def _init_container_metrics(self):
        return {
            "timestamps_s": [],
            "sample_milliseconds": [],
            "sys_cpu_times": [],
            "sys_cpu_percent": [],
            "sys_cpu_times_percent": [],
            "sys_cpu_stats": [],
            "sys_cpu_freq": [],
            "sys_virtual_memory": [],
            "sys_swap_memory": [],
            "sys_disk_io_counters": [],
            "sys_net_io_counters": [],
            "container_cpu_stats": {
                "cpu_usage": [], "user_seconds": [], "system_seconds": [],
                "system_cpu_usage": [],
                "online_cpus": [], "cpu_percent": [],
            },
            "container_memory_stats": {
                "current": [], "peak": [], "limit": [], "memory_percent": [],
                "file": [], "anon": [], "swap": [],
                "active_anon": [], "inactive_anon": [],
                "active_file": [], "inactive_file": [],
                "pgfault": [], "pgmajfault": [],
            },
            "container_io_stats": {
                "read_bytes": {}, "write_bytes": {},
                "read_ops": {}, "write_ops": {},
            },
            "container_network_stats": {},
            "container_pids_stats": {"current": []},
            "metadata": {
                "start_time": int(time.time() * 1000),
                "end_time": None,
            },
        }

    def collect_container_metrics(self, container, interval=0.1, stop_event=None, output_folder=None, save_to_file=True):
        """
        Collect metrics from a running Docker container by reading cgroup v2 and
        /proc files directly — avoiding Docker SDK stats API overhead.

        CPU and memory calculations follow:
        https://docs.docker.com/reference/api/engine/version/v1.45/#tag/Container/operation/ContainerStats

        Args:
            container (docker.models.containers.Container): The Docker container to monitor.
            interval (float): Sampling interval in seconds (default 0.1 = 100ms).
            stop_event (threading.Event): Optional event to signal when to stop.
            output_folder (str, optional): Run-specific output folder where the
              ID-qualified container metrics CSV is saved.
            save_to_file (bool): Whether to save CSV/JSON metric files to local disk (default: True).

        Returns:
            dict: Collected metrics.
        """
        print(f"Collecting container metrics for container {container.name} via cgroups/proc...")

        cgroup_path, collector_health = self.resolve_container_cgroup(container)
        pid = collector_health["container_pid"]

        nano_cpus = container.attrs.get('HostConfig', {}).get('NanoCpus', 0)
        TOTAL_SYSTEM_CPUS = os.cpu_count() or 1
        ONLINE_CPUS = max(1, round(nano_cpus / 1e9)) if nano_cpus > 0 else TOTAL_SYSTEM_CPUS

        CLK_TCK = os.sysconf('SC_CLK_TCK') if hasattr(os, 'sysconf') else 100
        NS_PER_TICK = 1_000_000_000 / CLK_TCK

        def _read_int(path):
            try:
                with open(path) as f:
                    v = f.read().strip()
                    return 0 if v == "max" else int(v)
            except Exception:
                return 0

        def read_cpu_stats():
            result = {
                "cpu_usage_ns": 0,
                "user_seconds": 0.0,
                "system_seconds": 0.0,
            }
            if not cgroup_path:
                return result
            try:
                with open(f"{cgroup_path}/cpu.stat") as f:
                    for line in f:
                        parts = line.split()
                        if len(parts) != 2:
                            continue
                        if parts[0] == "usage_usec":
                            result["cpu_usage_ns"] = int(parts[1]) * 1000
                        elif parts[0] == "user_usec":
                            result["user_seconds"] = int(parts[1]) / 1_000_000.0
                        elif parts[0] == "system_usec":
                            result["system_seconds"] = int(parts[1]) / 1_000_000.0
            except Exception:
                pass
            return result

        def read_system_cpu_ns():
            try:
                with open("/proc/stat") as f:
                    line = f.readline()
                return int(sum(int(x) for x in line.split()[1:]) * NS_PER_TICK)
            except Exception:
                return 0

        def read_memory_stats():
            result = {
                "current": 0, "peak": 0, "limit": 0,
                "file": 0, "anon": 0, "swap": 0,
                "active_anon": 0, "inactive_anon": 0,
                "active_file": 0, "inactive_file": 0,
                "pgfault": 0, "pgmajfault": 0,
            }
            if not cgroup_path:
                return result
            result["current"] = _read_int(f"{cgroup_path}/memory.current")
            result["peak"] = _read_int(f"{cgroup_path}/memory.peak")
            result["limit"] = _read_int(f"{cgroup_path}/memory.max")
            stat_map = {
                "file": "file", "anon": "anon",
                "active_anon": "active_anon", "inactive_anon": "inactive_anon",
                "active_file": "active_file", "inactive_file": "inactive_file",
                "pgfault": "pgfault", "pgmajfault": "pgmajfault",
            }
            try:
                with open(f"{cgroup_path}/memory.stat") as f:
                    for line in f:
                        parts = line.split()
                        if len(parts) == 2 and parts[0] in stat_map:
                            result[stat_map[parts[0]]] = int(parts[1])
            except Exception:
                pass
            result["swap"] = _read_int(f"{cgroup_path}/memory.swap.current")
            return result

        def read_blkio_stats():
            rb, wb, ro, wo = {}, {}, {}, {}
            if not cgroup_path:
                return rb, wb, ro, wo
            try:
                with open(f"{cgroup_path}/io.stat") as f:
                    for line in f:
                        parts = line.split()
                        if not parts:
                            continue
                        major = parts[0].split(":")[0]
                        r = w = rop = wop = 0
                        for token in parts[1:]:
                            if token.startswith("rbytes="):
                                r = int(token[7:])
                            elif token.startswith("wbytes="):
                                w = int(token[7:])
                            elif token.startswith("rios="):
                                rop = int(token[5:])
                            elif token.startswith("wios="):
                                wop = int(token[5:])
                        rb[major] = r
                        wb[major] = w
                        ro[major] = rop
                        wo[major] = wop
            except Exception:
                pass
            return rb, wb, ro, wo

        metrics = self._init_container_metrics()
        metrics["metadata"]["collector_health"] = collector_health

        streaming_mode = getattr(self, "streaming_mode", False)
        save_to_file = getattr(self, "save_to_file", save_to_file)
        update_interval = getattr(self, "update_interval", 1.0) or 1.0

        connection, channel = None, None
        amqp_buffer = []
        if streaming_mode and hasattr(self, "_connect_to_AMQP"):
            connection, channel = self._connect_to_AMQP()

        last_data_exportation = time.time()
        prev_cpu_ns = prev_sys_ns = 0
        first = True
        start_time = time.time()

        try:
            while not (stop_event and stop_event.is_set()):
                try:
                    container.reload()
                    if container.status != "running":
                        break
                except Exception:
                    break

                loop_start = time.time()
                timestamp_s = loop_start - start_time
                sample_ms = int(loop_start * 1000)

                host_sample = sample_host_metrics()
                cpu_stats = read_cpu_stats()
                curr_cpu_ns = cpu_stats["cpu_usage_ns"]
                curr_sys_ns = read_system_cpu_ns()
                cpu_percent = 0.0
                if not first:
                    cpu_delta = curr_cpu_ns - prev_cpu_ns
                    sys_delta = curr_sys_ns - prev_sys_ns
                    if sys_delta > 0:
                        cpu_percent = max(
                            0.0,
                            (cpu_delta * TOTAL_SYSTEM_CPUS) / sys_delta * 100.0,
                        )
                prev_cpu_ns = curr_cpu_ns
                prev_sys_ns = curr_sys_ns
                first = False

                mem = read_memory_stats()
                mem_pct = (mem["current"] / mem["limit"] * 100.0) if mem["limit"] > 0 else 0.0

                blk_rb, blk_wb, blk_ro, blk_wo = read_blkio_stats()
                net = read_container_network_stats(pid)
                pids_current = _read_int(f"{cgroup_path}/pids.current") if cgroup_path else 0

                metrics["timestamps_s"].append(timestamp_s)
                metrics["sample_milliseconds"].append(sample_ms)
                for key, value in host_sample.items():
                    metrics[key].append(value)

                metrics["container_cpu_stats"]["cpu_usage"].append(curr_cpu_ns)
                metrics["container_cpu_stats"]["user_seconds"].append(cpu_stats["user_seconds"])
                metrics["container_cpu_stats"]["system_seconds"].append(cpu_stats["system_seconds"])
                metrics["container_cpu_stats"]["system_cpu_usage"].append(curr_sys_ns)
                metrics["container_cpu_stats"]["online_cpus"].append(ONLINE_CPUS)
                metrics["container_cpu_stats"]["cpu_percent"].append(cpu_percent)

                metrics["container_memory_stats"]["current"].append(mem["current"])
                metrics["container_memory_stats"]["peak"].append(mem["peak"])
                metrics["container_memory_stats"]["limit"].append(mem["limit"])
                metrics["container_memory_stats"]["memory_percent"].append(mem_pct)
                metrics["container_memory_stats"]["file"].append(mem["file"])
                metrics["container_memory_stats"]["anon"].append(mem["anon"])
                metrics["container_memory_stats"]["swap"].append(mem["swap"])
                metrics["container_memory_stats"]["active_anon"].append(mem["active_anon"])
                metrics["container_memory_stats"]["inactive_anon"].append(mem["inactive_anon"])
                metrics["container_memory_stats"]["active_file"].append(mem["active_file"])
                metrics["container_memory_stats"]["inactive_file"].append(mem["inactive_file"])
                metrics["container_memory_stats"]["pgfault"].append(mem["pgfault"])
                metrics["container_memory_stats"]["pgmajfault"].append(mem["pgmajfault"])

                n = len(metrics["timestamps_s"])
                io_values = {
                    "read_bytes": blk_rb,
                    "write_bytes": blk_wb,
                    "read_ops": blk_ro,
                    "write_ops": blk_wo,
                }
                devices = set()
                for key, current_values in io_values.items():
                    devices.update(current_values)
                    devices.update(metrics["container_io_stats"][key])
                for major in devices:
                    for key, current_values in io_values.items():
                        series = metrics["container_io_stats"][key].setdefault(major, [])
                        while len(series) < n - 1:
                            series.append(0)
                        series.append(current_values.get(major, 0))

                for iface, idata in net.items():
                    if iface not in metrics["container_network_stats"]:
                        metrics["container_network_stats"][iface] = {
                            k: [] for k in ("rx_bytes", "tx_bytes", "rx_packets", "tx_packets",
                                            "rx_dropped", "tx_dropped", "rx_errors", "tx_errors")
                        }
                    for k in metrics["container_network_stats"][iface]:
                        metrics["container_network_stats"][iface][k].append(idata[k])

                metrics["container_pids_stats"]["current"].append(pids_current)

                # Periodic live CSV export & AMQP streaming flush
                if (streaming_mode or save_to_file) and (time.time() - last_data_exportation >= update_interval):
                    exported = False
                    if streaming_mode and hasattr(self, "_send_metrics_to_AMQP"):
                        connection, channel = self._send_metrics_to_AMQP(connection, channel, metrics, amqp_buffer)
                        exported = True
                    if save_to_file and output_folder:
                        csv_path = os.path.join(
                            output_folder,
                            f"container_metrics-{self.analysis_id}.csv",
                        )
                        save_csv(metrics, csv_path, append=True, start_idx=0)
                        exported = True
                    # Start a new chunk after any export so samples are not resent.
                    if exported:
                        metrics = self._init_container_metrics()
                    last_data_exportation = time.time()

                elapsed = time.time() - loop_start
                remaining = interval - elapsed
                if remaining > 0:
                    time.sleep(remaining)

        except Exception as e:
            print(f"Error collecting container metrics: {e}")

        metrics["metadata"]["end_time"] = int(time.time() * 1000)

        if streaming_mode and hasattr(self, "_send_metrics_to_AMQP"):
            # Publish the final sub-interval samples as well as any previously
            # buffered chunks. Otherwise the local CSV contains more samples
            # than the AMQP/GUI stream whenever the container exits between
            # periodic export boundaries.
            pending_metrics = metrics if metrics.get("timestamps_s") else {}
            if pending_metrics or amqp_buffer:
                connection, channel = self._send_metrics_to_AMQP(
                    connection,
                    channel,
                    pending_metrics,
                    amqp_buffer,
                )
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass

        if save_to_file and output_folder:
            csv_path = os.path.join(
                output_folder,
                f"container_metrics-{self.analysis_id}.csv",
            )
            save_csv(metrics, csv_path, append=True, start_idx=0)

        return metrics

    def sample_container_tick(self, container, prev_state=None):
        """
        Perform one synchronized resource sample tick for a container.

        CPU, memory, I/O, and task values come from cgroup v2; network counters
        come from the container process's network-namespace view in procfs.
        The caller stores the returned names under ``container_metrics``.
        """
        if prev_state is None:
            prev_state = {}

        cgroup_path, collector_health = self._require_container_cgroup(
            container,
            prev_state.get("cgroup_path"),
        )
        container_id = getattr(container, "id", container)

        def telemetry_error(source, error):
            raise CgroupTelemetryError(
                f"Cannot collect cgroup-v2 telemetry for container {container_id}: "
                f"failed to read {source}: {error}"
            ) from error

        # 1. Read CPU usage_usec, user_usec, system_usec
        cpu_ns = 0
        user_sec = 0.0
        sys_sec = 0.0
        try:
            with open(f"{cgroup_path}/cpu.stat") as f:
                for line in f:
                    parts = line.split()
                    if parts:
                        if parts[0] == "usage_usec":
                            cpu_ns = int(parts[1]) * 1000
                        elif parts[0] == "user_usec":
                            user_sec = int(parts[1]) / 1_000_000.0
                        elif parts[0] == "system_usec":
                            sys_sec = int(parts[1]) / 1_000_000.0
        except (OSError, ValueError, IndexError) as error:
            telemetry_error("cpu.stat", error)

        sys_ns = 0
        try:
            CLK_TCK = os.sysconf('SC_CLK_TCK') if hasattr(os, 'sysconf') else 100
            NS_PER_TICK = 1_000_000_000 / CLK_TCK
            with open("/proc/stat") as f:
                line = f.readline()
            sys_ns = int(sum(int(x) for x in line.split()[1:]) * NS_PER_TICK)
        except (OSError, ValueError) as error:
            telemetry_error("/proc/stat", error)

        has_cpu_baseline = "cpu_ns" in prev_state and "sys_ns" in prev_state
        prev_cpu = prev_state.get("cpu_ns", 0)
        prev_sys = prev_state.get("sys_ns", 0)

        nano_cpus = getattr(container, "attrs", {}).get("HostConfig", {}).get("NanoCpus", 0)
        TOTAL_SYSTEM_CPUS = os.cpu_count() or 1
        ONLINE_CPUS = max(1, round(nano_cpus / 1e9)) if nano_cpus > 0 else TOTAL_SYSTEM_CPUS

        cpu_delta = cpu_ns - prev_cpu
        sys_delta = sys_ns - prev_sys

        if has_cpu_baseline and sys_delta > 0 and cpu_delta >= 0:
            cpu_percent = round((cpu_delta / sys_delta) * TOTAL_SYSTEM_CPUS * 100.0, 2)
        else:
            cpu_percent = 0.0

        # 2. Read Memory
        memory_anon = 0
        memory_current = 0
        memory_file = 0
        mem_swap = 0
        mem_active_anon = 0
        mem_inactive_anon = 0
        mem_active_file = 0
        mem_inactive_file = 0
        mem_pgfault = 0
        mem_pgmajfault = 0

        try:
            with open(f"{cgroup_path}/memory.current") as f:
                memory_current = int(f.read().strip())
        except (OSError, ValueError) as error:
            telemetry_error("memory.current", error)
        try:
            with open(f"{cgroup_path}/memory.stat") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) == 2:
                        k, v = parts[0], int(parts[1])
                        if k == "anon":
                            memory_anon = v
                        elif k == "file":
                            memory_file = v
                        elif k == "active_anon":
                            mem_active_anon = v
                        elif k == "inactive_anon":
                            mem_inactive_anon = v
                        elif k == "active_file":
                            mem_active_file = v
                        elif k == "inactive_file":
                            mem_inactive_file = v
                        elif k == "pgfault":
                            mem_pgfault = v
                        elif k == "pgmajfault":
                            mem_pgmajfault = v
        except (OSError, ValueError) as error:
            telemetry_error("memory.stat", error)
        try:
            with open(f"{cgroup_path}/memory.swap.current") as f:
                mem_swap = int(f.read().strip())
        except (OSError, ValueError):
            # Swap accounting may be disabled even on an otherwise valid cgroup.
            pass

        # 3. Read Block IO
        tot_read = 0
        tot_write = 0
        tot_read_ops = 0
        tot_write_ops = 0
        try:
            with open(f"{cgroup_path}/io.stat") as f:
                for line in f:
                    parts = line.split()
                    for token in parts[1:]:
                        if token.startswith("rbytes="):
                            tot_read += int(token[7:])
                        elif token.startswith("wbytes="):
                            tot_write += int(token[7:])
                        elif token.startswith("rios="):
                            tot_read_ops += int(token[5:])
                        elif token.startswith("wios="):
                            tot_write_ops += int(token[5:])
        except (OSError, ValueError) as error:
            telemetry_error("io.stat", error)

        # 4. Read the number of tasks in the cgroup
        tasks_current = 0
        try:
            with open(f"{cgroup_path}/pids.current") as f:
                tasks_current = int(f.read().strip())
        except (OSError, ValueError) as error:
            telemetry_error("pids.current", error)

        # 5. Read counters from the container's network namespace.
        network_stats = read_container_network_stats(
            collector_health.get("container_pid", 0)
        )
        network_totals = {
            f"network_{field}": sum(
                interface_stats.get(field, 0)
                for interface_stats in network_stats.values()
            )
            for field in NETWORK_COUNTER_FIELDS
        }

        new_state = {
            "cgroup_path": cgroup_path,
            "collector_health": collector_health,
            "cpu_ns": cpu_ns,
            "sys_ns": sys_ns,
            "online_cpus": ONLINE_CPUS
        }

        tick_metrics = {
            "cpu_percent": cpu_percent,
            "user_seconds": user_sec,
            "system_seconds": sys_sec,
            "memory_current": memory_current,
            "memory_anon": memory_anon,
            "memory_file": memory_file,
            "memory_swap": mem_swap,
            "memory_active_anon": mem_active_anon,
            "memory_inactive_anon": mem_inactive_anon,
            "memory_active_file": mem_active_file,
            "memory_inactive_file": mem_inactive_file,
            "memory_pgfault": mem_pgfault,
            "memory_pgmajfault": mem_pgmajfault,
            "io_read_bytes": tot_read,
            "io_write_bytes": tot_write,
            "io_read_operations": tot_read_ops,
            "io_write_operations": tot_write_ops,
            "tasks_current": tasks_current,
        }
        tick_metrics.update(network_totals)

        return tick_metrics, new_state




    def run_docker_container(self, image, output_folder, experiment_id, timeout, env_vars=None):
        """
        Run a Docker container with the specified image and configuration.

        This method runs a Docker container using the provided image and mounts the
        specified output folder. It also sets up the environment variables and waits
        for the container to finish execution within the given timeout period.
        
        Threading is used for metrics collection since Docker API calls are I/O-bound 
        operations where the Python GIL is released during network/API calls. This 
        provides better performance than multiprocessing for this specific task while 
        maintaining lower resource usage.

        Args:
          image (docker.models.images.Image): The Docker image to run.
          output_folder (str): The path to the folder where the container's output will be stored.
          experiment_id (str): A unique identifier for the experiment.
          timeout (int): The maximum time (in seconds) to wait for the container
            to finish execution.

        Returns:
            tuple: (container, logs, metrics)
        """
        if env_vars is None:
            env_vars = {}

        client = self._require_docker()

        # Create the output folder if it doesn't exist
        os.makedirs(output_folder, exist_ok=True)

        # Add host UID/GID to environment variables for chown in container
        env_vars['HOST_UID'] = str(os.getuid())
        env_vars['HOST_GID'] = str(os.getgid())

        output_folder = os.path.abspath(output_folder)
        folder_name = os.path.basename(os.path.dirname(output_folder))
        if not folder_name:
            folder_name = 'code_runner'

        print(f"Running container secbench-{experiment_id} with {self.cpu_limit} CPUs" +
              f" and {self.mem_limit}b of RAM...")

        container = client.containers.run(
            image=image.id,
            name=f"secbench-{experiment_id}",
            detach=True,
            mounts=[
                {
                    'Type': 'bind',
                    'Source': output_folder,
                    'Target': f'/workspace/{folder_name}/results-{experiment_id}',
                    "ReadOnly": False
                },
            ],
            runtime=self.runtime,
            # Limits to #cpus CPUs worth of processing power, without limiting which CPUs are used
            nano_cpus=int(self.cpu_limit * 1e9),
            mem_limit=self.mem_limit,
            mem_swappiness=0,
            environment=env_vars
        )

        # Create a queue to store metrics
        metrics_queue = queue.Queue()
        stop_event = threading.Event()

        # Define a function to collect metrics and put them in the queue
        def collect_and_store_metrics():
            metrics = self.collect_container_metrics(container, interval=0.1, stop_event=stop_event, output_folder=output_folder)
            metrics_queue.put(metrics)

        # Start metrics collection in a separate thread
        metrics_thread = threading.Thread(target=collect_and_store_metrics)
        metrics_thread.daemon = True  # Make the thread exit when the main thread exits
        metrics_thread.start()

        # Wait for the container to finish
        timed_out = False
        interrupted = False
        try:
            result = container.wait(timeout=timeout)
            print('Container result:', result)
        except KeyboardInterrupt:
            # Stop gracefully: SecBench inside the container turns SIGTERM into
            # a clean stop and saves its data before the container is removed.
            print("\nCtrl+C received — stopping the container")
            container.stop(timeout=30)
            interrupted = True
        except Exception as e:
            print(f"Container Timed out: {e}")
            # Use stop() instead of kill() to allow trap cleanup to run
            # stop() sends SIGTERM (graceful), then SIGKILL after timeout
            container.stop(timeout=30)  # Wait 30 seconds for graceful shutdown
            timed_out = True

        # Signal the metrics thread to stop and get metrics from the queue
        stop_event.set()
        metrics_thread.join(timeout=5)  # Wait for the metrics thread to finish

        # Get metrics from the queue
        try:
            metrics = metrics_queue.get(timeout=1)
        except queue.Empty:
            metrics = {"error": "Failed to collect metrics"}

        # Get logs
        run_success, logs = self.get_container_metadata(container, timed_out)
        if interrupted:
            run_success = False

        return run_success, container, logs, metrics

    def remove_docker_container(self, container):
        """
        Remove a Docker container.
        This method forcefully removes a specified Docker container.
        Args:
            container (docker.models.containers.Container): The Docker container
                instance to be removed.
        """

        container.remove(force=True)

    def get_container_metadata(self, container, timed_out=False):
        """Retrieves metadata information from a Docker container including logs and exit status."""

        container_info = self._require_docker().api.inspect_container(container.id)
        oom_killed = container_info.get('State', {}).get('OOMKilled', False)
        exit_code = container_info.get('State', {}).get('ExitCode', 0)

        success = exit_code == 0

        if timed_out:
            msg = "Container terminated due to timeout. Experiment exceeded the allowed time limit"
            return success, msg
        if oom_killed or exit_code == 137:
            return success, "Container terminated due to resource exhaustion"
        else:
            return success, container.logs()
