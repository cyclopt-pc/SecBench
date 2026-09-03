# Prometheus common-interval sweep

All intervals are applied equally to Prometheus's cAdvisor and node-exporter scrape jobs and to cAdvisor housekeeping. The scrape timeout equals the tested interval.

| Interval | Complete scrapes | Exact cadence | cAdvisor success | cAdvisor duration p95 | Metrics/scrape median | Container median gap | Container max gap | Host median gap | Observer CPU | Observer RAM |
|---:|:---:|:---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 ms | no | no | 25.92% | 0.112 s | 0 | 0.287 s | 4.771 s | 0.100 s | 241.49% | 749.20 MB |
| 200 ms | no | no | 99.83% | 0.157 s | 5132 | 0.299 s | 0.596 s | 0.200 s | 155.54% | 375.52 MB |
| 300 ms | yes | no | 100.00% | 0.158 s | 5126 | 0.458 s | 0.811 s | 0.300 s | 104.19% | 287.63 MB |
| 500 ms | yes | no | 100.00% | 0.153 s | 5147 | 0.755 s | 1.002 s | 0.500 s | 64.71% | 215.56 MB |

## Verdict

The first tested interval with complete, non-empty scrapes for both targets was **300 ms**.
No tested interval reproduced its configured spacing exactly; the effective container cadence includes cAdvisor collection time.

## Incomplete-scrape details

### 100 ms

- cadvisor: 866 failed scrapes
- cadvisor: at least one scrape returned no target metrics

### 200 ms

- cadvisor: 1 failed scrapes
- cadvisor: at least one scrape returned no target metrics
