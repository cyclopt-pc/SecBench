# SecBench

`SecBench` is a Python performance benchmarking and monitoring utility. It can run a shell command, a Python/Node.js/R script, attach to existing process IDs, monitor the whole system, or track host processes and Docker containers together.

## Features

- Capture CPU, memory, I/O, process, and system-wide metrics during execution.
- Benchmark commands, scripts, or existing PIDs.
- Monitor the whole system until you stop it with Ctrl+C.
- Support Python, Node.js, and R script workflows.
- Optional live CSV output and AMQP metric streaming.
- Optional Docker and gVisor execution support.

## Installation

To install SecBench for use in your own projects, clone the repository and install it via pip:

```bash
git clone https://github.com/Eleftherk/SecBench.git
cd SecBench
pip install -e .
```

This will automatically install all necessary dependencies (including `numpy`, `psutil`, `docker`, etc.) and make the `secbench` module available globally.

### Optional runtimes:

- Python for script benchmarking.
- Node.js for `package.json`-based script benchmarking.
- R with `renv` for R script benchmarking.
- Docker if you want container-based benchmarking.

## Configuration

The package loads `.env` from the `secbench/` directory. Start from the template in [secbench/.env.template](secbench/.env.template) and copy it to [secbench/.env](secbench/.env) if you want AMQP streaming.

```env
AMQP_URL=
QUEUE_NAME=
UPDATE_INTERVAL=
```

`UPDATE_INTERVAL` controls how often live metrics are flushed when `live=True` or `streaming_mode=True`.

## Usage

Import the main class from Python and call the mode you need.

```python
from secbench import SecBench

bm = SecBench(interval=0.1)
results = bm.benchmark_command("python3 my_script.py")

print(results["exit_status"])
```

### Benchmark a script

```python
from secbench import SecBench

bm = SecBench(interval=0.1)
results = bm.benchmark_script(
    language="python",
    main_script="examples/my_script.py",
    requirements_file="examples/requirements.txt",
)
```

To run a script in an isolated Docker container, use `benchmark_script_docker`:

```python
results = bm.benchmark_script_docker(
    analysis_id="exp-1",
    language="python",
    language_version="3.9",
    main_script="main.py",
    requirements_file="requirements.txt"
)
```

Supported `language` values are `python`, `node.js`, and `r`.

### Benchmark existing PIDs

```python
from secbench import SecBench

bm = SecBench(interval=0.1)
results = bm.benchmark_pids([1234, 5678])
```

### Monitor the whole system

```python
from secbench import SecBench

bm = SecBench(interval=1.0)
results = bm.benchmark_system()
```

Press Ctrl+C to stop system monitoring.

### Hybrid monitoring

```python
from secbench import SecBench

bm = SecBench(interval=0.1)
results = bm.benchmark_hybrid(
    pids=[1234],
    containers=["my-container"],
)
```

## Docker mode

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

In that mode the tool benchmarks the configured script, then writes:

- `result-<analysis_id>.json`
- `statistics-<analysis_id>.json`
- `metadata-<analysis_id>.json`

## Outputs

SecBench returns a dictionary with raw samples and summary data. Typical fields include:

- `exit_status`
- `execution_start` and `execution_end`
- `std_out` and `err_out`
- CPU, memory, I/O, and system metrics collected over time

When live mode is enabled, the tool can also write periodic CSV output and publish buffered metrics to AMQP.

## Notes

- GPU collection is enabled automatically when `pynvml` is available and an NVIDIA GPU is detected.
- The package is intentionally lightweight and is meant to be used as a library from your own scripts or notebooks.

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

3. **Observer Effect Validation:**
   ```bash
   cd observer_effect_validation
   python3 run_experiment.py
   # Additional scripts are available in this directory for prometheus comparisons
   ```