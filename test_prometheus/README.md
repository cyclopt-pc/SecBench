# Prometheus 0.1-second observer-effect test

This isolated experiment repeats the canonical four-workload-container
Prometheus observer-effect setup with sub-second collection:

- Prometheus scrape and evaluation interval: 100 ms;
- Prometheus scrape timeout: 100 ms;
- cAdvisor housekeeping interval: 100 ms with dynamic housekeeping disabled;
- four Python workload containers;
- one external SecBench observer sampling the Prometheus, cAdvisor, and
  node-exporter containers at 1 second;
- six 120-second replicates by default, with the first 15 seconds excluded by
  sample timestamps.

Run it from the repository root with:

```bash
python test_prometheus/run_observer_effect.py
```

Each replicate is stored in `results_prometheus_0.1s_runN` and keeps both sides
of the experiment:

- `results-<analysis_id>/live_metrics-<analysis_id>.csv`: SecBench's raw measurements of the monitoring
  stack's observer overhead;
- `prometheus_query_results.json`: Prometheus's own timestamped query results
  over the complete observed period, including all cAdvisor container CPU and
  memory series so the four workload containers can be inspected without
  assuming a particular cAdvisor label format;
- `prometheus_samples.csv`: a flat export of the same Prometheus samples;
- `prometheus_scrape_health.json`: target success, sample counts, and maximum
  scrape duration over the final 30 seconds;
- `prometheus_interval_validation.json`: unique raw-source sample timestamps,
  their min/median/max gaps, and target success ratios. Repeated source
  timestamps expose stale values that a 100 ms range query would otherwise
  conceal;
- `experiment_metadata.json` and `result_validation.json`: reproducibility and
  SecBench result validation.

Aggregate CPU and RAM statistics are written to `summary.json`.
The aggregate summary also reports cAdvisor and node-exporter scrape-success
ratios and sets `container_telemetry_0.1s_achieved` only when cAdvisor succeeds
for at least 99% of evaluated points in every replicate. A configured 100 ms
interval is therefore not reported as achieved when Prometheus is merely
timing out or reusing stale values.

## Adaptive common-interval sweep

`run_interval_sweep.py` tests increasing intervals with the same value applied
to both Prometheus scrape jobs and to cAdvisor housekeeping:

```bash
python test_prometheus/run_interval_sweep.py
```

By default it tests `100, 300, 500, 600, 700, 800, 900, 1000 ms`. An interval
is considered complete when it has zero failed cAdvisor or node-exporter
scrapes, non-empty responses, and CPU and memory series for all four workload
containers. The report separately shows whether the effective source-sample
spacing reproduced the configured interval; this normally includes the time
cAdvisor spends collecting its next snapshot. Pass `--stop-at-first` when only
the first complete-scrape interval is needed.
Every interval retains raw Prometheus query JSON/CSV, scrape latency and metric
count statistics, source-sample intervals, SecBench observer overhead, and full
experiment metadata under `interval_sweep/interval_Nms/`. The evolving compact
report is `interval_sweep/RESULTS.md`, so an interrupted sweep remains useful
and can be resumed without overwriting completed intervals.

The runner refuses to overwrite existing result directories. It removes only
stale Docker resources carrying this test's dedicated experiment label. It
also verifies that all four workload containers are still running immediately
before the observer starts. Interrupted or invalid development runs are kept
under `invalid_runs/` and must not be used as experiment results.
