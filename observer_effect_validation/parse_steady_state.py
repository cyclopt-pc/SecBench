import os
import csv

current_dir = os.path.dirname(os.path.abspath(__file__))

experiments = {
    "exp_1s_all": {"label": "SecBench 1.0s (4 Cont + 11 PIDs)", "interval": 1.0, "path": "results_exp_1s_all_B"},
    "exp_0.1s_all": {"label": "SecBench 0.1s (4 Cont + 11 PIDs)", "interval": 0.1, "path": "results_exp_0.1s_all_B"},
    "exp_0.1s_2c": {"label": "SecBench 0.1s (2 Cont Only)", "interval": 0.1, "path": "results_exp_0.1s_2c_B"},
    "secbench_only_1s": {"label": "SecBench (Cont.-Only 1.0s)", "interval": 1.0, "path": "results_secbench_only_1s_B"},
    "secbench_only_0.1s": {"label": "SecBench (Cont.-Only 0.1s)", "interval": 1.0, "path": "results_secbench_only_0.1s_B"}, # B is monitored at 1s
    "prom_only": {"label": "Prometheus Stack (1.0s)", "interval": 1.0, "path": "results_prom_only_B"},
}

discard_seconds = 15.0

print("="*75)
print("               STEADY-STATE METRICS (EXCLUDING FIRST 15s WARM-UP)")
print("="*75)
print(f"{'Experiment Configuration':<35} | {'Avg CPU (%)':<11} | {'Avg RAM (MB)':<12}")
print("-"*75)

for name, info in experiments.items():
    csv_file = os.path.join(current_dir, info["path"], "results", "live_metrics.csv")
    if not os.path.exists(csv_file):
        print(f"{info['label']:<35} | {'File not found':<11} | {'-':<12}")
        continue

    # Note: since the observer B process always logs at 1.0s interval, discard_rows is always based on 1.0s
    discard_rows = int(discard_seconds / 1.0)
    
    cpu_values = []
    rss_values = []
    with open(csv_file, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        # Discard first N rows
        steady_rows = rows[discard_rows:]
        for row in steady_rows:
            try:
                cpu_val = row.get("cpu_percentages")
                mem_val = row.get("memory_values_rss")
                if cpu_val and mem_val:
                    cpu_values.append(float(cpu_val))
                    rss_values.append(float(mem_val) / (1024 * 1024))
            except Exception:
                pass

    if cpu_values:
        avg_cpu = sum(cpu_values) / len(cpu_values)
        avg_rss = sum(rss_values) / len(rss_values)
        print(f"{info['label']:<35} | {avg_cpu:10.2f}% | {avg_rss:10.2f} MB")
    else:
        print(f"{info['label']:<35} | {'No data':<11} | {'-':<12}")
print("="*75)
