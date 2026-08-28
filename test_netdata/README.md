# Netdata one-second observer-effect experiment

This runner compares Netdata with the Prometheus experiment using four identical
CPU-intensive worker containers. Netdata uses its documented host monitoring
mounts and privileges, explicitly configures `update every = 1`, and disables
anonymous telemetry. Its collector profile retains only `proc` (host CPU,
memory, disk, and network) and `cgroups` (container cgroups); it disables
application process-group (`apps`), traffic-control (`tc`), and optional
service/eBPF collectors. SecBench externally samples the Netdata container's
cgroup at one second for CPU and `memory.current` overhead.

Run one pilot replicate from the repository root:

```bash
.venv/bin/python test_netdata/run_observer_effect.py
```

The runner writes Netdata API info and native history only for the requested
host and worker-container charts in `netdata_target_history.jsonl`. It also
writes convenient JSON and CSV extracts for host CPU/RAM and every worker's
cgroup CPU and memory charts, plus the SecBench live CSV, result validation,
and reproducibility metadata under
`test_netdata/results_netdata_1s_pilot/`.

The focused comparison dataset retains host system, memory, disk, and network
charts together with every cgroup chart for the four named workload containers.
`netdata_target_manifest.json` records the exact host prefixes and container
targets used for that extraction.
