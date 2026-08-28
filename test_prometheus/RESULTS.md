# Prometheus 100 ms observer-effect result

## Verdict

The complete Prometheus stack did **not** achieve reliable 100 ms container
telemetry on this host with the tested cAdvisor metric set and four active
workload containers.

- node-exporter scrape success: **100.00%**;
- cAdvisor scrape success: **5.95% mean across six runs**;
- `container_telemetry_0.1s_achieved`: **false**;
- expected container samples per 120-second run at 100 ms: approximately
  **1,200 per series**;
- observed fresh samples for each workload-container CPU series: between
  **0 and 118**, depending on the run.

Prometheus attempted each target every 100 ms. A cAdvisor scrape that exceeded
the 100 ms timeout produced `up=0` and did not provide a fresh container metric
sample. The source-timestamp queries in each run distinguish fresh samples
from values repeated by a range query.

This result applies to the tested host, pinned images, enabled cAdvisor metric
set, and four-container workload. It demonstrates that this configuration did
not sustain 100 ms; it does not establish a universal lower bound for every
cAdvisor installation.

## Per-run results

| Run | Stack CPU | Stack RAM | cAdvisor success | node-exporter success | Fresh CPU samples per workload container | Median fresh-sample gap | Maximum gap |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 281.17% | 620.43 MB | 0.17% | 100.00% | 2 | 5.03–5.18 s | 5.18 s |
| 2 | 274.10% | 604.20 MB | 0.00% | 100.00% | 0 | — | — |
| 3 | 242.20% | 646.17 MB | 12.07% | 100.00% | 116–118 | 0.50–0.54 s | 4.94 s |
| 4 | 246.35% | 653.39 MB | 7.44% | 100.00% | 73–78 | 0.73–0.84 s | 13.92 s |
| 5 | 243.66% | 659.17 MB | 9.34% | 100.00% | 97–101 | 0.57–0.62 s | 21.73 s |
| 6 | 246.83% | 644.78 MB | 6.69% | 100.00% | 71–73 | 0.87–0.97 s | 19.83 s |

Across the six replicates, SecBench measured the three-container monitoring
stack at **255.72 ± 17.21% CPU** and **638.02 ± 21.21 MB** cgroup
`memory.current`. These overhead values characterize the attempted 100 ms
configuration, not a successfully achieved 100 ms container-telemetry mode.

## Result files

Each `results_prometheus_0.1s_runN` directory contains:

- `results-<analysis_id>/live_metrics-<analysis_id>.csv`: SecBench observer measurements;
- `result_validation.json`: steady-state SecBench CPU and RAM;
- `prometheus_samples.csv`: Prometheus-native samples;
- `prometheus_query_results.json`: raw Prometheus range-query responses;
- `prometheus_interval_validation.json`: target success and actual source
  timestamp gaps;
- `prometheus_scrape_health.json`: final-window scrape health;
- `experiment_metadata.json`: host, source, configuration, and image metadata.

The machine-readable aggregate is in `summary.json`.
