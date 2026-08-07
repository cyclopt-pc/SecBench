# SecBench

`SecBench` is a Python performance benchmarking and monitoring utility. It can run a shell command, a Python/Node.js/R script, attach to existing process IDs, monitor the whole system, or track host processes and Docker containers together.

## Features

- Capture CPU, memory, I/O, process, and system-wide metrics during execution.
- Benchmark commands, scripts, or existing PIDs.
- Monitor the whole system until you stop it with Ctrl+C.
- Support Python, Node.js, and R script workflows.
- Optional live CSV output and AMQP metric streaming.
- Optional Docker and gVisor execution support.
- Lightweight, low-overhead in-process telemetry collection.

## Prerequisites & Optional Dependencies

Depending on the chosen runtime mode, the following tools may be required:
*   **Python:** Version 3.8 or higher.
*   **Docker Engine:** Required for container-based isolation modes. [Install Docker](https://docs.docker.com/engine/install/)
*   **gVisor (`runsc`):** Required for hardened user-space kernel sandbox execution. [Install gVisor](https://gvisor.dev/docs/user_guide/install/)
*   **NVIDIA GPU:** PyNVML (`nvidia-ml-py`) is auto-detected to collect GPU metrics if NVIDIA drivers and hardware are present.

## Installation

To install SecBench for use in your own projects, clone the repository and install it via pip:

```bash
git clone https://github.com/Eleftherk/SecBench.git
cd SecBench
pip install -e .
```

This will automatically install all necessary dependencies (including `numpy`, `psutil`, `docker`, etc.) and make the `secbench` module available globally.

## Configuration & AMQP Broker Setup

To stream telemetry in real time, `SecBench` uses the Advanced Message Queuing Protocol (AMQP).

1. **Get an AMQP Connection URL:** Register for a free account on [CloudAMQP](https://www.cloudamqp.com/) or spin up a local RabbitMQ instance.
2. **Setup Environment Variables:** Copy [secbench/.env.template](secbench/.env.template) to `secbench/.env` and update the values:
   ```env
   AMQP_URL=amqps://your-instance-url/vhost
   QUEUE_NAME=secbench-telemetry
   UPDATE_INTERVAL=0.1
   ```
   *Note: `UPDATE_INTERVAL` controls the frequency at which live metrics are flushed to the AMQP broker.*

---

## API Parameter Reference

The core `SecBench` constructor accepts the following parameters:

```python
from secbench import SecBench

bm = SecBench(
    interval=0.1,
    cwd=None,
    ishost=False,
    save_to_file=False,
    streaming_mode=False,
    log_folder="results",
    amqp_url=None,
    queue_name=None,
    container_runtime="runc"
)
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `interval` | `float` | `0.1` | Sampling interval in seconds (minimum `0.01`s for sub-second precision). |
| `cwd` | `str` | `None` | The working directory from which commands/scripts are executed. |
| `ishost` | `bool` | `False` | Whether to monitor system-wide host metrics (CPU, RAM, network, I/O). |
| `save_to_file` | `bool` | `False` | Automatically writes steady-state telemetry to a local CSV file. |
| `streaming_mode` | `bool` | `False` | Enables outbound push streaming of metrics to the AMQP broker. |
| `log_folder` | `str` | `"results"` | Directory path where local CSV/JSON logs are written. |
| `amqp_url` | `str` | `None` | Connection string for the AMQP broker (overrides environment settings). |
| `queue_name` | `str` | `None` | Dedicated queue name for telemetry publishing (overrides environment). |
| `container_runtime`| `str` | `"runc"` | Set container sandbox level: `"runc"` (standard Docker) or `"runsc"` (gVisor). |

---

## Usage Examples

Import the main class from Python and call the mode you need.

### 1. Benchmark a standalone shell command
```python
from secbench import SecBench

bm = SecBench(interval=0.1)
results = bm.benchmark_command("python3 my_script.py")
print(f"Exit status: {results['exit_status']}")
```

### 2. Benchmark a script locally (Python/Node.js/R)
```python
results = bm.benchmark_script(
    language="python",
    main_script="examples/my_script.py",
    requirements_file="examples/requirements.txt",
)
```

### 3. Run a script inside an isolated Docker / gVisor container
```python
results = bm.benchmark_script_docker(
    analysis_id="exp-1",
    language="python",
    language_version="3.9",
    main_script="main.py",
    requirements_file="requirements.txt"
)
```

### 4. Monitor existing process IDs (recursive PID tree)
```python
results = bm.benchmark_pids([1234, 5678])
```

### 5. Monitor host processes and Docker containers together (Hybrid Mode)
```python
results = bm.benchmark_hybrid(
    pids=[1234],
    containers=["my-container"],
)
```

Hybrid samples preserve their sources instead of inserting cgroup values into
the process fields:

```python
results["memory_values"]       # PID tree only
results["container_metrics"]   # selected container cgroups
results["aggregated_metrics"]  # compatible PID + container calculations
```

The two additional fields are present only when at least one requested
container is accessible. `aggregated_metrics["memory_total_estimate"]` is
defined as process PSS plus container `memory.current`; it is an estimate, not
RSS or VMS. SecBench rejects a monitored PID that is already inside a selected
container to avoid double counting.

Pass only independent process roots in `pids`; descendants are discovered
recursively. If both a parent and its child are supplied, the child is removed
from the root list. For bounded collection, pass `duration=<seconds>` so the
collector stops and flushes pending CSV/AMQP output cleanly.

### 6. Monitor the whole system
```python
bm = SecBench(interval=1.0)
results = bm.benchmark_system() # Stop execution anytime with Ctrl+C
```

---

## Docker Mode Configuration

When the package runs inside a Docker container, `secbench/secbench.py` expects these environment variables:

- `ANALYSIS_ID`
- `EXPERIMENT_WORKDIR`
- `REQUIREMENTS_FILE`
- `EXPERIMENT_FILE`
- `RESULTS_FOLDER`
- `LANGUAGE`
- `PROCESS_TIMEOUT`
- `PROCESS_WARNING_TIMEOUT`
- `SAVE_TO_FILE` (optional)
- `STREAMING_MODE` (optional)
- `AMQP_URL` (optional)
- `QUEUE_NAME` (optional)

In that mode, the tool benchmarks the configured script, then writes:
- `result-<analysis_id>.json`
- `statistics-<analysis_id>.json`
- `metadata-<analysis_id>.json`

---

## Telemetry Outputs & Structure

`SecBench` yields structured telemetry outputs.

### Local CSV Telemetry (`live_metrics.csv`)
If `save_to_file=True`, the telemetry engine saves periodic snapshots:
```csv
sample_milliseconds,cpu_percentages,memory_values_rss,memory_values_pss,container_metrics_memory_current,container_metrics_memory_anon,aggregated_metrics_memory_total_estimate
1722880000100,2.4,104857600,94371840,209715200,157286400,304087040
1722880000200,2.6,105906176,95420416,210763776,158334976,306184192
```

The hybrid and secure-container names follow cgroup v2 directly:

| Result field | Source and meaning |
|---|---|
| `container_metrics_user_seconds` / `container_cpu_user_seconds` | `cpu.stat[user_usec]`, cumulative container user CPU time in seconds |
| `container_metrics_system_seconds` / `container_cpu_system_seconds` | `cpu.stat[system_usec]`, cumulative container system CPU time in seconds |
| `container_metrics_memory_current` | `memory.current`, memory currently charged to the selected cgroups |
| `container_metrics_memory_anon` | `memory.stat[anon]`, anonymous memory |
| `container_metrics_memory_file` | `memory.stat[file]`, filesystem-backed/file-cache memory |
| `container_metrics_memory_swap` | `memory.swap.current`, current swap usage |

Cgroup v2 does not expose container virtual-memory size, so there is no
container VMS field. Secure Docker/gVisor execution uses the same definitions
under its standalone `container_cpu_stats` and `container_memory_stats`
sections. In the AMQP/GUI CSV, the secure CPU-time fields flatten to
`container_cpu_stats_user_seconds` and
`container_cpu_stats_system_seconds`.

### JSON Summary Result (`result-<analysis_id>.json`)
```json
{
  "exit_status": 0,
  "execution_time_seconds": 12.34,
  "cpu_peak": 45.2,
  "ram_peak_mb": 376.83,
  "warnings": [],
  "telemetry_samples": 120
}
```

---

## Reactive Visual Analytics GUI

`SecBench` features an interactive Web GUI built with Dash and Plotly to visualize AMQP metrics streams in real time.

### Launching the Dashboard:
1. Navigate to the GUI folder and install UI-specific requirements:
   ```bash
   cd monitoring_gui
   pip install -r requirements.txt
   ```
2. Configure `monitoring_gui/.env` with your `AMQP_URL` and `QUEUE_NAME` (matching the benchmark settings).
3. Start the dashboard server:
   ```bash
   python3 run_gui.py
   ```
4. Access the reactive visual dashboard in your browser at `http://localhost:8050`.

---

## Reproducing the Paper Examples

To reproduce the examples presented in the SoftwareX manuscript, navigate to the respective example directories and execute the relevant scripts:

1. **Secure Sandboxed Execution (Example 1):**
   ```bash
   cd example_1
   python3 run_experiment.py
   ```

2. **Hybrid PID-Plus-Container Monitoring (Example 2):**
   ```bash
   cd example_2
   python3 run_experiment.py
   ```

3. **Observer Effect Validation (Table 5 & Prometheus Comparison):**
   ```bash
   cd observer_effect_validation
   python3 run_replicates.py
   python3 calculate_stats.py
   ```

   The replicate runner creates the complete six-run canonical dataset. See
   `observer_effect_validation/README.md` for A/B roles, validation, and the
   legacy exploratory scripts that must not feed the manuscript.
