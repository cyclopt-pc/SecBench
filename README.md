# SecBench

`SecBench` is a Python performance benchmarking and monitoring utility. It can run a shell command or Python/Node.js/R script, monitor existing process and container targets, or monitor the whole system.

## Features

- Capture CPU, memory, I/O, process, and system-wide metrics during execution.
- Benchmark commands and scripts, or monitor existing PID and container targets.
- Monitor the whole system until you stop it with Ctrl+C.
- Support Python, Node.js, and R script workflows.
- Optional live CSV output and AMQP metric streaming.
- Optional Docker and gVisor execution support.
- Lightweight, low-overhead telemetry collection.

## Requirements by mode

The core library supports host command, PID-target, and system monitoring on Python 3.9+
without Docker. Container and GUI features have additional requirements:

| Mode | Required software and host assumptions |
|---|---|
| Host command, PID-target, or system monitoring | Python 3.9+ and the core package. |
| Container-target monitoring or container execution | Linux host with cgroup v2 mounted at `/sys/fs/cgroup`, Docker Engine, and permission to access its socket. |
| gVisor execution | The Docker requirements plus `runsc` registered as a Docker runtime. |
| GPU telemetry | NVIDIA hardware, a compatible driver/NVML installation, and `nvidia-ml-py` (installed with the core package). GPU fields are omitted when unavailable. |
| Live GUI | An AMQP broker is required only when live streaming is enabled. |
| Node.js scripts | A supported `node` and `npm` installation. |
| R scripts | A supported `Rscript` installation, the `renv` R package, and the script's `renv.lock` dependencies. |

## Installation

Start from a clean virtual environment and install SecBench with all of its
Python dependencies:

```bash
git clone https://github.com/cyclopt-pc/SecBench.git
cd SecBench
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -e .
```

This single command installs the monitoring, Docker/Jinja, and Dash/Plotly
dependencies. Installing the Docker Python package does not start or contact
Docker Engine: SecBench connects to Docker only when a Docker-backed mode is
requested.

### Docker, cgroup v2, and gVisor setup

Container telemetry reads host cgroup-v2 files directly; it does not use
Docker's stats API. Confirm the required host setup before selecting a
container mode:

```bash
docker ps
test -f /sys/fs/cgroup/cgroup.controllers && cat /sys/fs/cgroup/cgroup.controllers
docker info --format '{{json .Runtimes}}'
```

For a rootful Docker installation, add the intended user to the Docker group
and sign in again before running the first command:

```bash
sudo usermod -aG docker "$USER"
```

Rootless Docker can work when cgroup v2 is enabled and the user has permission
to read the container cgroup hierarchy. SecBench resolves the hierarchy through
the container init PID, so systemd, cgroupfs, and rootless layouts need not use
one fixed Docker path. It reports an error instead of emitting zero container
metrics when the required cgroup files are unavailable.

For gVisor, install `runsc`, register it with Docker, then restart Docker. A
typical `/etc/docker/daemon.json` entry is:

```json
{
  "runtimes": {
    "runsc": {
      "path": "/usr/local/bin/runsc"
    }
  }
}
```

Verify that `docker info --format '{{json .Runtimes}}'` lists `runsc` before
using `execution_environment="docker-gvisor"`. Standard Docker (`runc`) and
gVisor (`runsc`) are different isolation modes; use gVisor for the hardened
sandbox path.

## Configuration & AMQP Broker Setup

To stream telemetry in real time, `SecBench` uses the Advanced Message Queuing Protocol (AMQP).

1. **Get an AMQP Connection URL:** Register for a free account on [CloudAMQP](https://www.cloudamqp.com/) or spin up a local RabbitMQ instance.
   For Docker/gVisor runs, the broker must also be reachable from inside the
   container, because the inner SecBench process streams the process-tree
   metrics from there.
2. **Setup Environment Variables:** Copy [src/secbench/.env.template](src/secbench/.env.template) to `src/secbench/.env` and update the values:
   ```env
   AMQP_URL=amqps://your-instance-url/vhost
   QUEUE_EXPIRATION_MINUTES=50
   UPDATE_INTERVAL=5
   ```
   Each run publishes to `secbench-<analysis_id>`; no separate queue name is
   configured. `QUEUE_EXPIRATION_MINUTES` is a positive number and defaults to
   50. RabbitMQ deletes the queue, including any messages still inside it,
   after it has been unused for at least that long. An active GUI consumer
   keeps the queue in use.
   `UPDATE_INTERVAL` is the integer number of seconds between CSV/AMQP
   flushes. It is separate from the constructor's floating-point `interval`,
   which controls metric sampling.

AMQP is optional. With `streaming_mode=False`, `AMQP_URL` is not required;
`save_to_file` controls local CSV output. For local streaming with GUI queue
discovery, enable RabbitMQ's management plugin and expose its HTTP API port:

```bash
docker run --rm -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 rabbitmq:3-management
```

For this local broker, use `AMQP_URL=amqp://guest:guest@localhost:5672/%2F`
in both SecBench and GUI environment files. This `localhost` URL works for host
runs and the GUI; inside a container, `localhost` is the container itself, so
use a broker address reachable from containers (for example CloudAMQP).

---

## API Parameter Reference

The core `SecBench` constructor accepts the following parameters:

```python
from secbench import SecBench

bm = SecBench(
    interval=0.1,
    cwd=".",
    ishost=True,
    execution_environment="host",
    process_timeout=3600,
    process_warning_timeout=1200,
    cpu_limit=4,
    mem_limit="8g",
    exclude_non_aggregated=False,
    save_to_file=True,
    streaming_mode=False,
)
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `interval` | `float` | `0.1` | Requested delay in seconds between host command, target, or system collection iterations. Collection time contributes to the achieved spacing. |
| `cwd` | `str` or path | `"."` | Workload folder: script paths are relative to it, the workload runs in it, and run-specific result directories are created in it. Docker/gVisor runs copy this folder into the image. See [Workload folder](#workload-folder-cwd). |
| `ishost` | `bool` | `True` | Identifies a host-side instance. SecBench sets this to `False` for its inner secure-container runner. |
| `execution_environment` | `str` | `"host"` | Execution mode: `"host"`, `"docker"`, or `"docker-gvisor"`. The last selects the `runsc` runtime. |
| `process_timeout` | `int` | `3600` | Maximum launched-workload execution time in seconds. |
| `process_warning_timeout` | `int` | `1200` | Seconds before SecBench emits the long-running-process warning. |
| `cpu_limit` | `int` or `float` | `4` | CPU quota requested for a SecBench-launched container. |
| `mem_limit` | `str` | `"8g"` | Memory limit requested for a SecBench-launched container. |
| `exclude_non_aggregated` | `bool` | `False` | Omits per-process identity fields that cannot be meaningfully combined across a process tree. |
| `save_to_file` | `bool` | `True` | Writes collected telemetry to local CSV files. |
| `streaming_mode` | `bool` | `False` | Enables outbound push streaming of metrics to the AMQP broker. |

Docker/gVisor execution uses a fixed 0.1-second interval for its inner process
and outer container collectors; the constructor's `interval` does not change it.

For Docker and gVisor execution, `process_timeout` starts when the inner
SecBench process launches the workload. The host-side emergency wait starts
shortly after the container starts and uses `process_timeout + 60` seconds.
This fixed allowance covers container startup and graceful finalization. Image
building and a command's
build-time `setup_script` occur before this outer wait, while script dependency
preparation performed inside the running container is included in it. The
additional allowance is only a deadline: it does not delay a container that
finishes normally.

---

## Usage Examples

Import the main class from Python and call the mode you need.

Call SecBench inside an `if __name__ == "__main__":` block, as the examples
below do. SecBench runs helper processes; on macOS and Windows, Python starts
them by re-running your main script, and the guard stops that re-run from
starting the benchmark again. On Linux, SecBench always starts them with
`fork`, so the guard is optional there but harmless.

### Workload folder (`cwd`)

`cwd` must be the folder of the project you measure: the workload's script or
binary and everything it needs. From there on, everything refers to that folder:

- `main_script`, `requirements_file`, `setup_script`, and relative paths inside
  a command start from `cwd`;
- the workload runs in `cwd`, and results are written to
  `<cwd>/results-<analysis_id>/`;
- Docker/gVisor runs copy only `cwd` into the image, so files outside it are not
  available to the workload.

A typical layout:

```text
~/tools/SecBench/             <- the tool (keep it outside cwd)
├── src/secbench/.env         <- SecBench settings, set once for all projects
└── src/monitoring_gui/.env   <- GUI broker settings
~/projects/myproject/
├── run_benchmark.py          <- calls SecBench
└── workload/                 <- cwd
    ├── main.py               <- main_script="main.py"
    ├── src/helper.py
    ├── requirements.txt      <- requirements_file="requirements.txt"
    └── results-<id>/         <- created by SecBench
```

```python
# run_benchmark.py
from pathlib import Path
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(cwd=Path(__file__).parent / "workload")
    results = bm.benchmark_script("python", "main.py", "requirements.txt")
```

SecBench's own settings live in the SecBench folder (`src/secbench/.env`,
created from `src/secbench/.env.template`; see
[Configuration & AMQP Broker Setup](#configuration--amqp-broker-setup)), not in
the workload folder. They are needed only for streaming and to change
`UPDATE_INTERVAL`; without the file, SecBench uses its defaults. Docker/gVisor
runs pass the values to the container as environment variables, and the file is
not copied with SecBench. The GUI has its own `src/monitoring_gui/.env`.

Keep SecBench outside `cwd`: it is the tool, not part of what you measure, and
its `.env` (broker credentials) must not end up in the copied folder.

A relative `cwd`, including the default `"."`, is relative to the directory you
start Python from, not to the SecBench installation or to the file you run.
Use an absolute path or `Path(__file__).parent / "workload"` as above.

For target and system monitoring nothing is launched, so `cwd` only sets where
results are written.

#### How Docker/gVisor runs use `cwd`

- SecBench copies its own code (without `.env`) and `cwd` into a temporary
  build folder in the system temp directory (`$TMPDIR`, usually `/tmp`), builds
  the image from it, and deletes the folder right after the build. The temp
  directory needs free space roughly equal to the size of `cwd`.
- `results-*` folders and `Dockerfile-*` files at the top of `cwd` are not
  copied into the image.
- The name of the `cwd` folder must not clash with SecBench's own files inside
  the container (for example `secbench` or `utils`).
- Only `results-<analysis_id>/` comes back from the container; anything the
  workload writes elsewhere is deleted with the container. To keep its own
  files, the workload writes them under `results-$ANALYSIS_ID/` (the
  `ANALYSIS_ID` environment variable is set in the container):

  ```python
  import os
  out = f"results-{os.environ['ANALYSIS_ID']}/workload-output"
  os.makedirs(out, exist_ok=True)
  ```

  On the host, files stay wherever the workload writes them.
- The workload can modify anything under `results-<analysis_id>/`, including
  `live_metrics-<analysis_id>.csv`, so treat those files as untrusted when the
  workload is untrusted. `container_metrics-<analysis_id>.csv` is written by
  the host-side collector.

### Common behaviour

Every benchmark method accepts an optional `analysis_id`. If it is omitted,
SecBench generates a unique ID. The ID is used in the run directory and output
filenames; it is not repeated as a column in the metric CSVs. After the call,
the selected values are available as `bm.analysis_id` and
`bm.results_folder_path`.

For host execution and monitoring, the returned dictionary contains metric
samples only when `save_to_file=False` and `streaming_mode=False`. Otherwise,
samples are exported to CSV/AMQP; to reload the saved process and container
samples, call `bm.load_metrics_from_csv()` and then `bm.get_raw_results()`
(host `sys_*` fields are not reloaded).

`benchmark_script()` and `benchmark_command()` select the execution path from the constructor's
`execution_environment`: `"host"` runs locally, `"docker"` uses standard
Docker, and `"docker-gvisor"` uses the registered `runsc` runtime. Container
script execution additionally requires `language_version`.

Pressing Ctrl+C stops a run without losing samples. For scripts and commands,
SecBench stops the measured process tree (or gracefully stops the container),
saves the remaining CSV samples and the metadata, and returns the results with
`terminated` set to `True`. System and target monitoring, which normally end
with Ctrl+C, also save every sample before returning.

### 1. Benchmark a standalone shell command
```python
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(interval=0.1)
    results = bm.benchmark_command("python3 my_script.py", analysis_id="command-1")
    print(f"Exit status: {results['exit_status']}")
```

To run an arbitrary command or compatible binary in Docker or gVisor, place
all required files under `cwd`, which can be anywhere on disk. SecBench copies
that complete workspace into the image, as it does for containerized scripts,
and keeps the generated Dockerfile in the results folder:

```python
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(
        interval=0.1,
        cwd="command_workspace",
        execution_environment="docker-gvisor",
    )
    run_success, dockerfile_path, results_folder, logs, container_metrics = (
        bm.benchmark_command(
            command="./bin/application --config config.json",
            analysis_id="command-1",
            setup_script="setup.sh",
        )
    )
```

Containerized command mode uses SecBench's fixed `python:3.12-bookworm` base.
The monitored application can use any compatible language or runtime prepared
by the optional setup file. The setup path is relative to `cwd`, must remain
inside that directory, and is invoked as `sh <setup_script>` during image
construction before monitoring begins. It can install runtimes or libraries,
compile code, and grant targeted executable permissions, for example:

```sh
#!/bin/sh
set -eu

apt-get update
apt-get install -y --no-install-recommends default-jre-headless
rm -rf /var/lib/apt/lists/*
chmod +x ./bin/application
```

The setup file itself does not require executable permission. Files executed
directly, such as `./bin/application`, do; grant that permission in setup or
preserve it in the source workspace. Do not apply executable permission to all
workspace files. Setup runs during the ordinary Docker image build—even when
the workload later uses gVisor—so it must be trusted. Setup is rejected for
host command execution rather than being run implicitly on the host.

### 2. Benchmark a script locally (Python/Node.js/R)
```python
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(interval=0.1, cwd="workload")
    results = bm.benchmark_script(
        language="python",
        main_script="main.py",
        requirements_file="requirements.txt",
        analysis_id="host-script-1",
    )
```

Paths are relative to `cwd` (see [Workload folder](#workload-folder-cwd));
absolute paths are also accepted on the host.
`language` must be `"python"`, `"node.js"`, or `"r"`. `requirements_file` is
the language's dependency file, relative to `cwd`: `requirements.txt` for
Python, `package.json` for Node.js, or `renv.lock` for R. Node.js and R install
the dependencies in the folder of that file (`npm install` / `renv::restore()`);
for Node.js, the main script must be in that folder or a subfolder of it, for
example `package.json` at the top of `cwd` and `main_script="src/index.js"`.
SecBench removes the `node_modules`, `renv`, and `.Rprofile` it created and
keeps ones that already existed (npm may also create `package-lock.json`).

### 3. Run a script inside an isolated Docker / gVisor container
```python
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(
        interval=0.1,
        cwd="workload",
        execution_environment="docker-gvisor",
    )
    run_success, dockerfile_path, results_folder_path, container_logs, container_metrics = bm.benchmark_script(
        analysis_id="secure-script-1",
        language="python",
        language_version="3.9-slim",
        main_script="main.py",
        requirements_file="requirements.txt",
    )
```

Python Docker and gVisor workloads must select Python 3.9 or newer. SecBench
rejects older Python image versions before starting a Docker build because the
dependencies installed in the secure image no longer support Python 3.8.
For container scripts, `main_script` and `requirements_file` must be inside
`cwd` (subfolders are allowed), because only `cwd` is copied into the image;
see [How Docker/gVisor runs use `cwd`](#how-dockergvisor-runs-use-cwd).
`language_version` is the tag of the `python`, `node`, or `rocker/r-ver` base
image.

### 4. Monitor existing process and container targets

The same method covers PID-only, container-only, and combined monitoring.

```python
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(interval=0.1, save_to_file=False)

    # Existing PID trees
    results = bm.benchmark_targets(
        pids=[1234, 5678],
        analysis_id="pid-targets-1",
    )

    # Existing containers
    results = bm.benchmark_targets(
        containers=["app-1", "app-2"],
        duration=30,
        analysis_id="container-targets-1",
    )

    # Host PID trees and containers in one sampling loop
    results = bm.benchmark_targets(
        pids=[1234],
        containers=["app-1", "app-2"],
        analysis_id="combined-targets-1",
    )
```

Combined-target samples preserve their sources instead of inserting cgroup values into
the process fields:

```python
results["memory_values"]       # PID tree only
results["container_metrics"]   # selected container cgroups
results["container_app_1_metrics"]  # app-1 cgroup only
results["container_app_2_metrics"]  # app-2 cgroup only
results["aggregated_metrics"]  # compatible PID + container calculations
```

The container fields are present only when at least one requested container is
accessible. Each selected container receives a name-qualified field of the form
`container_<safe_name>_metrics` in addition to the existing `container_metrics`
sum. Each raw telemetry field above is a list of samples.
`results["aggregated_metrics"][0]["memory_total_estimate"]` reads the first
aggregate RAM estimate when samples are available. This estimate is
defined as process PSS plus container `memory.current`; it is an estimate, not
RSS or VMS. SecBench rejects a monitored PID that is already inside a selected
container to avoid double counting.

Pass only independent process roots in `pids`; descendants are discovered
recursively. If both a parent and its child are supplied, the child is removed
from the root list. For bounded collection, pass `duration=<seconds>` so the
collector stops and flushes pending CSV/AMQP output cleanly.

Target and system monitoring use `append=True` by default. Reusing an explicit
`analysis_id` therefore appends new samples to its existing live CSV;
container availability events are appended to the existing JSONL file. Absolute
sample timestamps expose any gap between monitoring sessions, and CPU percentage
starts from a fresh baseline. Pass `append=False` to require completely new
output. Reuse an ID only to continue the same kind of monitoring with the same
named container targets because CSV schemas are not merged. Command and script
execution continue to require new output.

Calling `benchmark_targets()` without a PID or container is rejected; use
`benchmark_system()` for system-only monitoring. With PID targets, monitoring
stops when any selected root PID exits or the optional duration expires. With
container targets only, use `duration` or stop manually with Ctrl+C. Container
sampling failures do not stop the monitoring loop while the same container can
recover. Each row reports the number successfully sampled in
`container_metrics_available_containers`. A container is counted only after all
required cgroup files (`cpu.stat`, `memory.current`, `memory.stat`, `io.stat`,
and `pids.current`) have been read successfully. An unavailable container
contributes nothing to that iteration; other available containers and any PID
targets continue to contribute normally. If every selected container is
unavailable, the initialized container fields remain zero and the availability
count is zero, distinguishing missing container telemetry from a complete
zero-usage sample.

The potentially recoverable states include `restarting`, `exited`, `created`,
and `paused`; a temporary Docker communication failure is recorded as
`unknown`. After a failed sample, SecBench clears the cached cgroup path so the
same container ID can resolve its new cgroup after recovery. Its first recovered
CPU percentage is zero while a new counter baseline is established; the other
successfully read values are still reported. A removed, `removing`, or `dead`
target cannot recover with the same identity, so the monitoring session stops with
`exit_status=-1`, `terminated=False`, and an `err_out` value that identifies the
container and reason.

When `save_to_file=True`, every failed container in every affected iteration is
appended as one JSON object to
`container_unavailable-<analysis_id>.jsonl`. Simultaneous failures therefore
produce separate records with the same sample timestamp. This recovery behavior
applies to `benchmark_targets()`; secure Docker/gVisor execution uses its
separate collector. Target selection is strict: if any requested PID is invalid
or inaccessible, SecBench rejects the complete call before monitoring starts
instead of silently monitoring a subset.

### 5. Monitor the whole system
```python
from secbench import SecBench

if __name__ == "__main__":
    bm = SecBench(interval=1.0)
    results = bm.benchmark_system()  # Stop execution anytime with Ctrl+C
```

---

## Docker Mode Configuration

When the package runs inside a Docker container, `src/secbench/secbench.py` expects these environment variables:

- `BENCHMARK_MODE` (`script` or `command`; defaults to `script`)
- `BENCHMARK_COMMAND` (command mode only)
- `ANALYSIS_ID`
- `EXPERIMENT_WORKDIR`
- `REQUIREMENTS_FILE` (script mode only)
- `EXPERIMENT_FILE` (script mode only)
- `RESULTS_FOLDER`
- `LANGUAGE` (script mode only)
- `PROCESS_TIMEOUT`
- `PROCESS_WARNING_TIMEOUT`
- `SAVE_TO_FILE` (optional)
- `STREAMING_MODE` (optional)
- `AMQP_URL` (optional)
- `QUEUE_EXPIRATION_MINUTES` (optional; defaults to 50)
- `UPDATE_INTERVAL` (optional; defaults to 5)

The host-side SecBench sets these when it starts the container; the local
`src/secbench/.env` file is not copied into the image. The monitored workload does
not receive `AMQP_URL` or `QUEUE_EXPIRATION_MINUTES`.

In that mode, the tool benchmarks the configured script or command, then writes:

- `results-<analysis_id>/live_metrics-<analysis_id>.csv`: process-tree telemetry collected by the inner SecBench instance.
- `results-<analysis_id>/container_metrics-<analysis_id>.csv`: synchronized host-system and cgroup-v2 telemetry collected independently by the outer host-side collector.
- `results-<analysis_id>/statistics-<analysis_id>.json`: processed time series and numerical summaries, with the inner raw measurements included under `raw`.
- `results-<analysis_id>/metadata-<analysis_id>.json`: workload PID, start/end timestamps, exit status, stdout/stderr, and termination flags.

The two CSV files are created when `save_to_file=True`, which is the default.
Because container samples are flushed periodically, the `container_metrics`
value returned by container-backed `benchmark_script()` or `benchmark_command()` contains only the final unflushed
chunk and may be empty. In file-saving mode, the ID-qualified container metrics CSV is the
complete container time series.

Each outer CSV row uses one `sample_ms` value for its `sys_*` host fields and
`container_*` cgroup fields. The reads occur sequentially within that sampling
iteration, so they share a sampling tick without claiming hardware-level
simultaneity. The inner benchmarker intentionally does not collect system
metrics because its `/proc` and network view can be namespaced by Docker or
gVisor.

When Docker or gVisor stops a running benchmark with `SIGTERM`, the container
forwards the signal to SecBench. SecBench terminates the launched process tree,
captures its available stdout and stderr, flushes the final local and AMQP
metric batches, and writes execution metadata before the container exits.
Docker's eventual `SIGKILL` cannot be handled if that graceful cleanup exceeds
the container stop allowance.
Timed-out secure executions write metadata with `exit_status=-1`,
`terminated=true`, and any stdout/stderr captured before termination. They do
not produce a statistics JSON because the workload did not complete.

## Troubleshooting

| Symptom | Check and resolution |
|---|---|
| `Docker-backed monitoring requires a reachable Docker Engine` | Run `docker ps`. Start Docker or fix socket permissions before monitoring container targets or using Docker/gVisor execution. Host-only modes do not require Docker. |
| `Cannot collect cgroup-v2 telemetry` | Confirm cgroup v2 with `test -f /sys/fs/cgroup/cgroup.controllers`; ensure the Docker user can read the container cgroup files. This is especially important with rootless Docker or a restricted host mount. |
| `unknown or invalid runtime name: runsc` | Install/register `runsc`, restart Docker, and verify `docker info --format '{{json .Runtimes}}'`. |
| AMQP connection or queue error | Check `AMQP_URL` and `QUEUE_EXPIRATION_MINUTES` in `src/secbench/.env`, verify the broker is reachable, or set `streaming_mode=False` for local-only collection. If `secbench-<analysis_id>` already exists with incompatible arguments, choose another ID or explicitly delete that queue after preserving any needed messages. |
| GPU fields are absent | Check `nvidia-smi`; SecBench omits GPU fields when NVML, drivers, or NVIDIA hardware are unavailable. |
| Node.js or R script fails before monitoring | Confirm `node --version` / `npm --version` or `Rscript --version`, then install the script dependencies. |

---

## Telemetry Outputs & Structure

`SecBench` yields structured telemetry outputs.

### Detailed metric reference

The following tables contain the complete metric definitions. Modes are
abbreviated as Cmd (host command), Host
(host-side script), Tgt (existing PID targets, container targets, or both), Sys
(system-only), and D/G (script or command executed in Docker or gVisor).

#### System-wide metrics

These values describe the host rather than a selected process or container. An
asterisk denotes the listed dictionary's flattened subfields.

| Metric group | Flattened result field(s) |
|---|---|
| Host CPU time | `sys_cpu_times_{user,nice,system,idle,iowait,irq,softirq,steal,guest,guest_nice}` |
| Host CPU usage | `sys_cpu_percent` |
| CPU-state percentages | `sys_cpu_times_percent_*` |
| CPU statistics | `sys_cpu_stats_{ctx_switches,interrupts,soft_interrupts}` |
| CPU frequency | `sys_cpu_freq_{current,min,max}` |
| Host physical memory | `sys_virtual_memory_{total,available,percent,used,free,active,inactive,buffers,cached,shared,slab}` |
| Host swap | `sys_swap_memory_{total,used,free,percent,sin,sout}` |
| Global disk I/O | `sys_disk_io_counters_{read/write_count,read/write_bytes,read/write_time}` |
| Global network I/O | `sys_net_io_counters_{bytes/packets_sent/recv,errin,errout,dropin,dropout}` |
| System GPU telemetry | `sys_gpu_{gpu/mem_util_percent,mem_used,mem_free,mem_total,power_w,clock_mhz}` |

| Metric group | Source | Modes |
|---|---|---|
| Host CPU time | `psutil.cpu_times()` | Cmd, Host, Tgt, Sys, D/G |
| Host CPU usage | `psutil.cpu_percent()` | Cmd, Host, Tgt, Sys, D/G |
| CPU-state percentages | `psutil.cpu_times_percent()` | Cmd, Host, Tgt, Sys, D/G |
| CPU statistics | `psutil.cpu_stats()` | Cmd, Host, Tgt, Sys, D/G |
| CPU frequency | `psutil.cpu_freq()` | Cmd, Host, Tgt, Sys, D/G |
| Host physical memory | `psutil.virtual_memory()` | Cmd, Host, Tgt, Sys, D/G |
| Host swap | `psutil.swap_memory()` | Cmd, Host, Tgt, Sys, D/G |
| Global disk I/O | `psutil.disk_io_counters()` | Cmd, Host, Tgt, Sys, D/G |
| Global network I/O | `psutil.net_io_counters()` | Cmd, Host, Tgt, Sys, D/G |
| System GPU telemetry | NVIDIA NVML | Cmd, Host, Tgt, Sys; GPU only |

#### Process-tree metrics

Values are aggregated across the selected roots and their recursively
discovered descendants. In D/G execution, these fields describe the sandboxed
workload processes and remain distinct from the outer container-cgroup
measurements.

| Metric group | Flattened result field(s) |
|---|---|
| Process CPU usage | `cpu_percentages` |
| Process CPU time | `cpu_times_{user,system,iowait}` |
| Core memory values | `memory_values_{rss,uss,pss,vms,shared,swap}` |
| Additional memory values | `memory_values_{text,data}` |
| Process I/O | `io_values_{read/write_chars,read/write_bytes,read/write_count}` |
| Context switches | `ctx_switches_{voluntary,involuntary}` |
| Threads and file descriptors | `num_threads`, `num_fds` |
| Scheduling data | `nice`, `ionice`, `cpu_num`, `status` |
| Identity and lifecycle metadata | `gids`, `uids`, `ppid`, `name`, `create_time`, `terminal`, `username` |
| Process GPU telemetry | `gpu_process_{mem_used,sm_util,mem_util}` |

| Metric group | Source | Modes |
|---|---|---|
| Process CPU usage | `psutil.Process.cpu_percent()` | Cmd, Host, Tgt, D/G |
| Process CPU time | `cpu_times()` | Cmd, Host, Tgt, D/G |
| Core memory values | `memory_full_info()` | Cmd, Host, Tgt, D/G |
| Additional memory values | `memory_full_info()` where available | Cmd, Host, Tgt, D/G |
| Process I/O | `io_counters()` | Cmd, Host, Tgt, D/G |
| Context switches | `num_ctx_switches()` | Cmd, Host, Tgt, D/G |
| Threads and file descriptors | `num_threads()`, `num_fds()` | Cmd, Host, Tgt, D/G |
| Scheduling data | Process scheduler/status APIs | Cmd, Host, Tgt, D/G |
| Identity and lifecycle metadata | Process metadata APIs | Cmd, Host, Tgt, D/G |
| Process GPU telemetry | NVIDIA NVML process APIs | Cmd, Host, Tgt; GPU only |

Non-portable process fields are emitted with safe defaults when the host API
does not expose them. Detailed identity and scheduling fields can be suppressed
with `exclude_non_aggregated=True`.

#### Container metrics and CSV fields

Tgt records combined values under `container_metrics_*` and each container
separately under `container_{name}_metrics_*`; D/G records the compact fields
shown in the local `container_metrics-<analysis_id>.csv`.

| Metric | Target CSV field |
|---|---|
| CPU usage percentage | `container_metrics_cpu_percent` |
| User CPU time | `container_metrics_user_seconds` |
| System CPU time | `container_metrics_system_seconds` |
| CPU normalization inputs | -- |
| Current memory | `container_metrics_memory_current` |
| Peak, limit, and percentage | -- |
| Anonymous and file memory | `container_metrics_memory_{anon,file}` |
| Swap | `container_metrics_memory_swap` |
| Active/inactive memory | `container_metrics_memory_{active/inactive_anon,active/inactive_file}` |
| Page faults | `container_metrics_memory_{pgfault,pgmajfault}` |
| Block-I/O bytes | `container_metrics_io_{read,write}_bytes` |
| Block-I/O operations | `container_metrics_io_{read,write}_operations` |
| Network counters | `container_metrics_network_{rx,tx}_{bytes,packets,dropped,errors}` |
| Current tasks | `container_metrics_tasks_current` |

| Metric | D/G local CSV field |
|---|---|
| CPU usage percentage | `container_cpu_percent` |
| User CPU time | `container_cpu_user_seconds` |
| System CPU time | `container_cpu_system_seconds` |
| CPU normalization inputs | `container_cpu_usage_ns`, `container_system_cpu_usage_ns`, `container_online_cpus` |
| Current memory | `container_memory_current` |
| Peak, limit, and percentage | `container_memory_{peak,limit,percent}` |
| Anonymous and file memory | `container_memory_{anon,file}` |
| Swap | `container_memory_swap` |
| Active/inactive memory | `container_memory_{active/inactive_anon,active/inactive_file}` |
| Page faults | `container_memory_{pgfault,pgmajfault}` |
| Block-I/O bytes | `container_blk_{read,write}_bytes` |
| Block-I/O operations | `container_blk_{read,write}_ops` |
| Network counters | `container_net_{rx,tx}_{bytes,packets,dropped,errors}` |
| Current tasks | `container_pids_current` |

| Metric | Source | Modes |
|---|---|---|
| CPU usage percentage | `cpu.stat` and `/proc/stat` deltas | Tgt, D/G |
| User CPU time | `cpu.stat[user_usec]` | Tgt, D/G |
| System CPU time | `cpu.stat[system_usec]` | Tgt, D/G |
| CPU normalization inputs | `cpu.stat`, host CPU time, quota | D/G |
| Current memory | `memory.current` | Tgt, D/G |
| Peak, limit, and percentage | `memory.peak`, `memory.max`, derived | D/G |
| Anonymous and file memory | `memory.stat` | Tgt, D/G |
| Swap | `memory.swap.current` | Tgt, D/G |
| Active/inactive memory | `memory.stat` | Tgt, D/G |
| Page faults | `memory.stat` | Tgt, D/G |
| Block-I/O bytes | `io.stat` | Tgt, D/G |
| Block-I/O operations | `io.stat` | Tgt, D/G |
| Network counters | `/proc/<pid>/net/dev` | Tgt, D/G |
| Current tasks | `pids.current` | Tgt, D/G |

Cgroup v2 does not provide container VMS, RSS, USS, or PSS equivalents;
SecBench therefore does not create such container fields. Target-mode values
are sums across the selected independent containers. In the D/G AMQP/GUI CSV,
the nested dictionaries retain the prefixes `container_cpu_stats_*`,
`container_memory_stats_*`, `container_io_stats_*`,
`container_network_stats_*`, and `container_pids_stats_*` rather than the
compact local names.

#### Compatible target aggregate metrics

These metrics are produced in Tgt whenever containers are selected.

| Metric | Flattened result field |
|---|---|
| CPU usage percentage | `aggregated_metrics_cpu_percent` |
| User CPU time | `aggregated_metrics_user_seconds` |
| System CPU time | `aggregated_metrics_system_seconds` |
| Application RAM estimate | `aggregated_metrics_memory_total_estimate` |
| Swap | `aggregated_metrics_memory_swap` |
| Storage read bytes | `aggregated_metrics_io_read_bytes` |
| Storage write bytes | `aggregated_metrics_io_write_bytes` |
| Current tasks | `aggregated_metrics_tasks_current` |

| Metric | Definition | Modes |
|---|---|---|
| CPU usage percentage | Process-tree CPU percentage + container-cgroup CPU percentage | Tgt |
| User CPU time | Process user seconds + cgroup user seconds | Tgt |
| System CPU time | Process system seconds + cgroup system seconds | Tgt |
| Application RAM estimate | Process PSS + cgroup `memory.current` | Tgt |
| Swap | Process swap + cgroup `memory.swap.current` | Tgt |
| Storage read bytes | Process storage-read bytes + cgroup read bytes | Tgt |
| Storage write bytes | Process storage-write bytes + cgroup write bytes | Tgt |
| Current tasks | Process thread count + cgroup `pids.current` | Tgt |

The application RAM value is an explicit estimate for disjoint host-process
and container workloads; it is not labelled RSS, PSS, or VMS. Container-only
and process-only values without compatible definitions are not copied into
this aggregate dictionary.

### CSV telemetry

When `save_to_file=True`, command, target, and system monitoring write
flattened samples to
`<cwd>/results-<analysis_id>/live_metrics-<analysis_id>.csv`. Combined-target rows include the
summed `container_metrics_*`, per-container `container_<safe_name>_metrics_*`,
and compatible `aggregated_metrics_*` columns.
Command monitoring also writes `metadata-<analysis_id>.json`; host-side
`benchmark_script()` receives the same file because it runs the prepared script
through command monitoring. Target and system modes do not create this
execution-metadata file because SecBench does not launch their monitored targets.
For example:
```csv
sample_milliseconds,cpu_percentages,container_metrics_available_containers,container_metrics_memory_current,container_worker_1_metrics_available,container_worker_1_metrics_memory_current,container_worker_2_metrics_available,container_worker_2_metrics_memory_current,aggregated_metrics_memory_total_estimate
1722880000100,2.4,2,209715200,True,104857600,True,104857600,304087040
1722880000200,2.6,1,104857600,True,104857600,False,,200278016
```

In the second row, only one of the two selected containers produced a complete
sample. Its values are still combined with the PID contribution; the unavailable
container contributes nothing to that row. Its per-container availability field
is `False`, while its metric cells are blank so missing telemetry cannot be
mistaken for zero usage. Every per-container group also contains the exact
`container_id` and `container_name`; the safe name in the column prefix replaces
punctuation with underscores, and a short ID is added if two names normalize to
the same prefix.

### Container availability event file

Target monitoring creates
`results-<analysis_id>/container_unavailable-<analysis_id>.jsonl` only when
`save_to_file=True` and at least one container sample fails. Each line is an
independent event:

```json
{"sample_milliseconds":1722880000200,"container_id":"abc123","container_name":"worker-1","status":"restarting","reason":"cgroup_unavailable","error":"Cannot collect cgroup-v2 telemetry for container abc123: missing required files: cpu.stat"}
```

The `status` is the Docker state observed after the cgroup failure. The `reason`
distinguishes a temporary cgroup failure, temporary Docker unavailability,
permanent container state, or removal. JSONL is append-only, so an extended
outage produces one event per container per failed iteration.

Cgroup v2 does not expose container virtual-memory size, so there is no
container VMS field. Secure Docker/gVisor execution uses the same definitions
under its standalone `container_cpu_stats` and `container_memory_stats`
sections. In the AMQP/GUI CSV, the secure CPU-time fields flatten to
`container_cpu_stats_user_seconds` and
`container_cpu_stats_system_seconds`.

Secure Docker/gVisor execution additionally writes
`container_metrics-<analysis_id>.csv` in its `results-<analysis_id>/`
directory. Its fields use the standalone
`container_*` names shown above together with the canonical `sys_*` host names.
The inner process collector writes
`live_metrics-<analysis_id>.csv` in the same directory.

When live AMQP messages are consumed by the GUI, it writes one flattened file
per queue as `src/monitoring_gui/results/<queue_name>.csv`. These GUI files are
consumer-side copies and are separate from SecBench's local CSV files.
SecBench owns each `secbench-<analysis_id>` queue and refreshes its expiration
lease whenever it publishes a metrics batch. The GUI opens queues passively, so
it reports an error instead of creating a missing run queue. Legacy
queues previously configured through `QUEUE_NAME` are not deleted
automatically.

### Execution JSON files

Command and host-script execution write the metadata document below. Successful
secure Docker/gVisor execution writes both documents based on the collected
inner-process data:

| File | Actual top-level contents |
|---|---|
| `statistics-<analysis_id>.json` | `timeseries` (timestamps, normalized CPU, RSS and USS), `numericals` (execution time and CPU, memory, and I/O summaries), `metadata`, and `raw` telemetry. |
| `metadata-<analysis_id>.json` | Written for command, host-script, and secure script/command execution. Contains `target_process_pid`, `execution_start`, `execution_end`, `exit_status`, `std_out`, `err_out`, `terminated`, and `skip_benchmarking`. |

No `result-<analysis_id>.json` file is produced.

---

## Reactive Visual Analytics GUI

`SecBench` features an interactive Web GUI built with Dash and Plotly to visualize AMQP metrics streams in real time.

The dashboard defaults to light mode. Use the **Appearance** selector in the
header to switch between light and dark mode; your choice is saved in your browser.
The visualization view displays the selected charts without summary metric cards.

### Launching the Dashboard:
1. After installing SecBench from the repository root, enter the GUI folder:
   ```bash
   cd src/monitoring_gui
   ```
2. Copy `.env.example` to `.env` in `src/monitoring_gui` and configure it with the
   same `AMQP_URL` used by SecBench.
3. Start the dashboard server:
   ```bash
   python3 run_gui.py
   ```
4. Open the URL printed in the terminal, normally `http://127.0.0.1:8050`.
   The GUI can select another port if 8050 is occupied.
5. Select the `secbench-<analysis_id>` queue after the SecBench run has created
   it. The GUI does not create queues itself.

The GUI reads the broker URL only from `src/monitoring_gui/.env` at startup.
Change that file and restart the dashboard to switch brokers. The page displays
only the hostname, with no editable URL field or credentials. Neither `config.json`
nor a separately exported `AMQP_URL` overrides this setting.

If `AMQP_URL` is missing or invalid, broker discovery and consumer startup are
disabled; existing CSV files can still be viewed. Discovery requests do not follow
redirects to other URLs.

---

## Contributors

See [CONTRIBUTORS.md](CONTRIBUTORS.md) for the project contributors.

## License

SecBench is distributed under the Apache License 2.0 (`Apache-2.0`).
See [LICENSE.txt](LICENSE.txt) for the full licence text.

## Citation

If you use SecBench, please cite version v1.0.0:
<https://github.com/cyclopt-pc/SecBench/tree/v1.0.0>.
