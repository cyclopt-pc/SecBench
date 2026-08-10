import os
import sys
import re
import statistics
import json

from experiment_utils import read_metric_means

current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
paper_path = os.path.join(parent_dir, "paper.tex")

# 1. Read CSV averages (excluding first 15s)
experiments = {
    "secbench_only_1s": {"label": "SecBench (Cont.-Only 1.0s)", "interval": 1.0, "path": "results_secbench_only_1s_B"},
    "secbench_only_0.1s": {"label": "SecBench (Cont.-Only 0.1s)", "interval": 1.0, "path": "results_secbench_only_0.1s_B"}, # Observer B logs at 1.0s
    "exp_1s_all": {"label": "SecBench 1.0s All", "interval": 1.0, "path": "results_exp_1s_all_B"},
    "exp_0.1s_all": {"label": "SecBench 0.1s All", "interval": 0.1, "path": "results_exp_0.1s_all_B"},
    "exp_0.1s_2c": {"label": "SecBench 0.1s 2c", "interval": 0.1, "path": "results_exp_0.1s_2c_B"},
    "prom_only": {"label": "Prometheus Stack (3 Cont.)", "interval": 1.0, "path": "results_prom_only_B", "source": "container"},
}

csv_data = {}
num_runs = 6

for name, info in experiments.items():
    run_results = []
    for run_index in range(1, num_runs + 1):
        csv_file = os.path.join(
            current_dir,
            f"{info['path']}_run{run_index}",
            "results",
            "live_metrics.csv",
        )
        if not os.path.exists(csv_file):
            raise FileNotFoundError(f"missing canonical replicate: {csv_file}")
        run_results.append(
            read_metric_means(csv_file, source=info.get("source", "process"))
        )

    cpu_means = [result["avg_cpu"] for result in run_results]
    ram_means = [result["avg_ram_mb"] for result in run_results]
    csv_data[name] = {
        "cpu": round(statistics.mean(cpu_means), 2),
        "rss": round(statistics.mean(ram_means), 2),
        "cpu_std": round(statistics.stdev(cpu_means), 2),
        "ram_std": round(statistics.stdev(ram_means), 2),
    }

prometheus_300ms_summary = os.path.join(
    parent_dir,
    "test_prometheus",
    "prometheus_300ms_replicates",
    "summary.json",
)
if not os.path.exists(prometheus_300ms_summary):
    raise FileNotFoundError(
        f"missing replicated 300 ms summary: {prometheus_300ms_summary}"
    )
with open(prometheus_300ms_summary, "r", encoding="utf-8") as summary_file:
    prom_300ms = json.load(summary_file)
if prom_300ms.get("replicates") != num_runs:
    raise ValueError("the Prometheus 300 ms summary does not contain six replicates")
if not prom_300ms.get("all_runs_scrape_complete"):
    raise ValueError("at least one Prometheus 300 ms replicate was incomplete")
csv_data["prom_300ms"] = {
    "cpu": round(prom_300ms["cpu_percent_mean"], 2),
    "rss": round(prom_300ms["ram_mb_mean"], 2),
    "cpu_std": round(prom_300ms["cpu_percent_sample_stddev"], 2),
    "ram_std": round(prom_300ms["ram_mb_sample_stddev"], 2),
}

# 2. Parse paper.tex table
if not os.path.exists(paper_path):
    print(f"Error: paper.tex not found at {paper_path}")
    sys.exit(1)

with open(paper_path, "r") as f:
    tex_content = f.read()

# Locate the table content between \midrule and \bottomrule
table_match = re.search(r'\\begin{tabular}{lclcc}(.*?)\\end{tabular}', tex_content, re.DOTALL)
if not table_match:
    print("Error: Could not locate Table 5 in paper.tex")
    sys.exit(1)

table_rows = table_match.group(1).split(r"\\")

# Map of table rows to key names
row_mapping = {
    r"\textit{SecBench} (Cont.-Only) & 1.0": "secbench_only_1s",
    r"\textit{SecBench} (Cont.-Only) & 0.1": "secbench_only_0.1s",
    r"\textit{SecBench} & 1.0\,s & 4 Containers, 11 PIDs": "exp_1s_all",
    r"\textit{SecBench} & 0.1\,s & 4 Containers, 11 PIDs": "exp_0.1s_all",
    r"\textit{SecBench} & 0.1\,s & 2 Containers": "exp_0.1s_2c",
    r"Prometheus Stack (3 Cont.) & 1.0": "prom_only",
    r"Prometheus Stack (3 Cont.) & 0.3": "prom_300ms",
}

print("="*90)
print("             DATA CONSISTENCY CHECKER FOR PAPER.TEX (7-ROW EDITION)")
print("="*90)
print(f"{'Configuration':<35} | {'CSV CPU/RAM':<15} | {'Paper CPU/RAM':<15} | {'Status':<10}")
print("-"*90)

all_match = True
for row in table_rows:
    row_clean = row.strip()
    matched_key = None
    matched_name = None
    for key, name in row_mapping.items():
        if key in row_clean:
            matched_key = key
            matched_name = name
            break
            
    if matched_key:
        parts = [p.strip() for p in row_clean.split("&")]
        if len(parts) >= 5:
            cpu_str = parts[3].replace(r"\%", "").strip()
            ram_str = parts[4].replace(r"\,MB", "").strip()
            
            try:
                paper_cpu = float(cpu_str)
                paper_ram = float(ram_str)
            except ValueError:
                print(f"Failed to parse values from row: {row_clean}")
                all_match = False
                continue
            
            csv_vals = csv_data.get(matched_name)
            if not csv_vals:
                print(f"{matched_name:<35} | {'No CSV Data':<15} | {paper_cpu:.2f}%/{paper_ram:.2f} | Error")
                all_match = False
                continue
            
            cpu_diff = abs(csv_vals["cpu"] - paper_cpu)
            ram_diff = abs(csv_vals["rss"] - paper_ram)
            
            # Check consistency (allowing up to 0.05 difference for rounding anomalies)
            if cpu_diff <= 0.05 and ram_diff <= 0.05:
                status = "OK"
            else:
                status = "MISMATCH"
                all_match = False
            
            print(f"{matched_name:<35} | {csv_vals['cpu']:>5.2f}%/{csv_vals['rss']:>6.2f} | {paper_cpu:>5.2f}%/{paper_ram:>6.2f} | {status}")

print("="*90)
if all_match:
    print("SUCCESS: All paper metrics are 100% consistent with the raw CSV telemetry!")
else:
    print("WARNING: Some mismatching metrics were detected between the paper and the raw CSVs.")
print("="*90)
sys.exit(0 if all_match else 1)
