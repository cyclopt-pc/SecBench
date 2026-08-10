# Exploratory eight-container sampling-interval comparison

This is one 120-second exploratory run per configuration, not a replicated manuscript result.

| System | Configured interval | Completed/fresh sampling result | Observer CPU | Observer RAM |
|---|---:|---|---:|---:|
| SecBench | 100 ms | mean 116.0 ms; median 115.0 ms; p95 128.0 ms | 13.80% | 229.57 MB (process-tree RSS) |
| Prometheus + cAdvisor + node-exporter | 300 ms | cAdvisor success 100.00%; fresh container median 451.4 ms; maximum 761.0 ms | 105.78% | 304.46 MB (cgroup memory.current) |

Prometheus scrape completion and the interval between fresh cAdvisor samples are reported separately. The RAM columns use different accounting domains and must not be interpreted as directly equivalent.
