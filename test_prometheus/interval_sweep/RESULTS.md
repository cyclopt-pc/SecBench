# Prometheus common-interval sweep

All intervals are applied equally to Prometheus's cAdvisor and node-exporter scrape jobs and to cAdvisor housekeeping. The scrape timeout equals the tested interval.

| Interval | Complete scrapes | Exact interval achieved | cAdvisor success | cAdvisor duration p95 | Metrics/scrape median | Container median gap | Container max gap | Host median gap | Observer CPU | Observer RAM |
|---:|:---:|:---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 ms | no | no | 0.42% | 0.101 s | 0 | 15.428 s | 58.150 s | 0.100 s | 254.11% | 640.67 MB |
| 200 ms | no | no | 99.83% | 0.163 s | 5418 | 0.303 s | 0.600 s | 0.200 s | 159.31% | 395.76 MB |
| 300 ms | yes | no | 100.00% | 0.162 s | 5403 | 0.452 s | 0.853 s | 0.300 s | 111.07% | 302.66 MB |
| 500 ms | yes | no | 100.00% | 0.149 s | 5403 | 0.737 s | 1.003 s | 0.500 s | 68.73% | 214.39 MB |
| 600 ms | yes | no | 100.00% | 0.163 s | 5403 | 0.904 s | 1.203 s | 0.600 s | 56.65% | 200.49 MB |
| 700 ms | yes | no | 100.00% | 0.166 s | 5403 | 1.069 s | 1.402 s | 0.700 s | 50.44% | 186.67 MB |
| 800 ms | yes | no | 100.00% | 0.162 s | 5403 | 1.222 s | 1.602 s | 0.800 s | 44.82% | 178.78 MB |
| 900 ms | yes | no | 100.00% | 0.160 s | 5418 | 1.323 s | 1.800 s | 0.900 s | 39.83% | 171.55 MB |
| 1000 ms | yes | no | 100.00% | 0.156 s | 5403 | 1.466 s | 1.991 s | 1.000 s | 36.48% | 162.89 MB |

## Verdict

The first tested interval with complete, non-empty scrapes for both targets was **300 ms**.
No tested interval reproduced its configured spacing exactly; the effective container sampling interval includes cAdvisor collection time.

## Incomplete-scrape details

### 100 ms

- cadvisor: 1193 failed scrapes
- cadvisor: at least one scrape returned no target metrics

### 200 ms

- cadvisor: 1 failed scrapes
- cadvisor: at least one scrape returned no target metrics
