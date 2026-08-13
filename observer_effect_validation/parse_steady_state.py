import os

from experiment_utils import read_metric_means, resolve_live_metrics_path

current_dir = os.path.dirname(os.path.abspath(__file__))

experiments = {
    "exp_1s_all": {"label": "SecBench 1.0s (4 Cont + 11 PIDs)", "interval": 1.0, "path": "results_exp_1s_all_B"},
    "exp_0.1s_all": {"label": "SecBench 0.1s (4 Cont + 11 PIDs)", "interval": 0.1, "path": "results_exp_0.1s_all_B"},
    "exp_0.1s_2c": {"label": "SecBench 0.1s (2 Cont Only)", "interval": 0.1, "path": "results_exp_0.1s_2c_B"},
    "secbench_only_1s": {"label": "SecBench (Cont.-Only 1.0s)", "interval": 1.0, "path": "results_secbench_only_1s_B"},
    "secbench_only_0.1s": {"label": "SecBench (Cont.-Only 0.1s)", "interval": 1.0, "path": "results_secbench_only_0.1s_B"}, # B is monitored at 1s
    "prom_only": {"label": "Prometheus Stack (1.0s)", "interval": 1.0, "path": "results_prom_only_B", "source": "container"},
}

print("="*75)
print("               STEADY-STATE METRICS (EXCLUDING FIRST 15s WARM-UP)")
print("="*75)
print(f"{'Experiment Configuration':<35} | {'Avg CPU (%)':<11} | {'Avg RAM (MB)':<12}")
print("-"*75)

for name, info in experiments.items():
    try:
        csv_file = resolve_live_metrics_path(os.path.join(current_dir, info["path"]))
    except FileNotFoundError:
        print(f"{info['label']:<35} | {'File not found':<11} | {'-':<12}")
        continue

    result = read_metric_means(csv_file, source=info.get("source", "process"))
    print(
        f"{info['label']:<35} | {result['avg_cpu']:10.2f}% | "
        f"{result['avg_ram_mb']:10.2f} MB"
    )
print("="*75)
