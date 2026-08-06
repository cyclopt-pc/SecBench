import os
import csv
import numpy as np

current_dir = os.path.dirname(os.path.abspath(__file__))

experiments = {
    "secbench_only_1s": {"label": "SecBench (Cont.-Only 1.0s)", "base_path": "results_secbench_only_1s_B"},
    "secbench_only_0.1s": {"label": "SecBench (Cont.-Only 0.1s)", "base_path": "results_secbench_only_0.1s_B"},
    "exp_1s_all": {"label": "SecBench 1.0s All", "base_path": "results_exp_1s_all_B"},
    "exp_0.1s_all": {"label": "SecBench 0.1s All", "base_path": "results_exp_0.1s_all_B"},
    "exp_0.1s_2c": {"label": "SecBench 0.1s 2c", "base_path": "results_exp_0.1s_2c_B"},
    "prom_only": {"label": "Prometheus Stack (3 Cont.)", "base_path": "results_prom_only_B"},
}

discard_seconds = 15.0
num_runs = 6

def parse_run(base_path, run_idx):
    path = f"{base_path}_run{run_idx}"
    csv_file = os.path.join(current_dir, path, "results", "live_metrics.csv")
    if not os.path.exists(csv_file):
        # Fallback to no-suffix if run_idx == 1 and no suffix exists
        if run_idx == 1:
            csv_file = os.path.join(current_dir, base_path, "results", "live_metrics.csv")
            if not os.path.exists(csv_file):
                return None
        else:
            return None
            
    discard_rows = int(discard_seconds / 1.0)
    cpu_values = []
    rss_values = []
    with open(csv_file, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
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
        return np.mean(cpu_values), np.mean(rss_values)
    return None

def main():
    print("="*90)
    print("             OBSERVER EFFECT TELEMETRY STATS ACROSS ALL RUNS")
    print("="*90)
    print(f"{'Configuration':<35} | {'Avg CPU (%)':<18} | {'Avg RAM (MB)':<18}")
    print("-"*90)
    
    for name, info in experiments.items():
        base_path = info["base_path"]
        run_cpus = []
        run_rams = []
        for r in range(1, num_runs + 1):
            res = parse_run(base_path, r)
            if res:
                run_cpus.append(res[0])
                run_rams.append(res[1])
                
        if run_cpus:
            mean_cpu = np.mean(run_cpus)
            std_cpu = np.std(run_cpus)
            mean_ram = np.mean(run_rams)
            std_ram = np.std(run_rams)
            
            print(f"{info['label']:<35} | {mean_cpu:6.2f}% ± {std_cpu:5.2f}% | {mean_ram:6.2f} ± {std_ram:5.2f} MB")
        else:
            print(f"{info['label']:<35} | {'No Data Found':<18} | {'-':<18}")
    print("="*90)

if __name__ == "__main__":
    main()
