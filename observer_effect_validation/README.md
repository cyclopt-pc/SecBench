# Observer-effect experiment dataset

The canonical experiment entry point is:

```bash
python run_replicates.py
```

It creates six fresh replicates for each of the five SecBench configurations
and the three-container Prometheus stack. A SecBench `A` result records the
workload telemetry collected by the instance under test. Its corresponding
`B` result records that SecBench instance's process-tree overhead. The
Prometheus configuration has only a `B` result because its overhead is read
from the three monitoring containers' cgroups.

Only directories ending in `_run1` through `_run6` are canonical replicates.
Unsuffixed directories are temporary and are removed after each replicate is
archived. The runner refuses to overwrite an existing canonical replicate, so
reviewed historical outputs must be deleted before starting a clean dataset.

PID arguments contain independent roots only. SecBench recursively discovers
their descendants. In particular, the host workload is passed as one parent
PID, and observer B is passed only the SecBench A parent PID.

Every result directory contains:

- `results-<analysis_id>/live_metrics-<analysis_id>.csv`: raw telemetry for newly generated runs;
- `experiment_metadata.json`: code, host, Docker, image, sampling, and
  replicate metadata;
- `result_validation.json`: sample counts and the steady-state CPU/RAM mean.

The first 15 seconds are removed using `sample_milliseconds`, not by dropping
a fixed number of rows. The six-run summary is generated with:

```bash
python calculate_stats.py
```

`verify_paper_data.py` also uses all six canonical replicates. The standalone
`run_prometheus_clean.py`, `run_prometheus_sequentially.py`,
`run_prometheus_overhead.py`, and `run_prometheus_full_overhead.py` are legacy
or exploratory runners and are not part of the manuscript dataset.
