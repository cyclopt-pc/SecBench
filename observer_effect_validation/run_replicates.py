import os
import sys
import shutil
import subprocess
import time

current_dir = os.path.dirname(os.path.abspath(__file__))

# Suffixes to backup after each run
dirs_to_backup = [
    "results_secbench_only_1s_A",
    "results_secbench_only_1s_B",
    "results_secbench_only_0.1s_A",
    "results_secbench_only_0.1s_B",
    "results_prom_only_B",
    "results_exp_1s_all_A",
    "results_exp_1s_all_B",
    "results_exp_0.1s_all_A",
    "results_exp_0.1s_all_B",
    "results_exp_0.1s_2c_A",
    "results_exp_0.1s_2c_B"
]

def backup_run(run_number):
    print(f"\n--- Backing up directories to run {run_number} ---")
    for d in dirs_to_backup:
        src = os.path.join(current_dir, d)
        dst = os.path.join(current_dir, f"{d}_run{run_number}")
        if os.path.exists(src):
            shutil.rmtree(dst, ignore_errors=True)
            shutil.copytree(src, dst)
            print(f"Backed up {d} -> {os.path.basename(dst)}")
        else:
            print(f"Warning: source directory {d} not found for backup.")

def main():
    # We want to run 5 more times: run 2, 3, 4, 5, 6.
    start_run = 2
    end_run = 6
    
    for r in range(start_run, end_run + 1):
        print("\n" + "="*80)
        print(f"                    STARTING REPLICATE RUN {r} / {end_run}")
        print("="*80)
        
        # 1. Run container only comparison (secbench 1s, secbench 0.1s, prometheus)
        print("Running run_container_only_comparison.py...")
        subprocess.run([sys.executable, "run_container_only_comparison.py"], cwd=current_dir, check=True)
        
        # 2. Run other secbench experiment configs (exp_1s_all, exp_0.1s_all, exp_0.1s_2c)
        print("Running run_experiment.py...")
        subprocess.run([sys.executable, "run_experiment.py"], cwd=current_dir, check=True)
        
        # 3. Backup the results with the current run suffix
        backup_run(r)
        
        print(f"\nRun {r} finished successfully and backed up.")
        time.sleep(5)

if __name__ == "__main__":
    main()
