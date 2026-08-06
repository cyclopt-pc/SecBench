import os
import sys
import shutil
import subprocess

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
    copied_sources = []
    for d in dirs_to_backup:
        src = os.path.join(current_dir, d)
        dst = os.path.join(current_dir, f"{d}_run{run_number}")
        if os.path.exists(src):
            if os.path.exists(dst):
                raise FileExistsError(
                    f"Refusing to overwrite canonical replicate directory: {dst}. "
                    "Delete reviewed historical results before a clean rerun."
                )
            shutil.copytree(src, dst)
            copied_sources.append(src)
            print(f"Backed up {d} -> {os.path.basename(dst)}")
        else:
            raise FileNotFoundError(f"required result directory was not generated: {src}")

    # Working directories are not extra replicates. Remove them only after all
    # eleven result directories were copied successfully.
    for src in copied_sources:
        shutil.rmtree(src)

def main():
    # A clean dataset always consists of exactly six newly generated replicates.
    start_run = 1
    end_run = 6

    existing_replicates = [
        os.path.join(current_dir, f"{directory}_run{run_number}")
        for directory in dirs_to_backup
        for run_number in range(start_run, end_run + 1)
        if os.path.exists(os.path.join(current_dir, f"{directory}_run{run_number}"))
    ]
    if existing_replicates:
        formatted = "\n".join(existing_replicates)
        raise FileExistsError(
            "Clean rerun refused because canonical replicate directories already exist:\n"
            f"{formatted}"
        )
    
    for r in range(start_run, end_run + 1):
        print("\n" + "="*80)
        print(f"                    STARTING REPLICATE RUN {r} / {end_run}")
        print("="*80)
        
        # 1. Run container only comparison (secbench 1s, secbench 0.1s, prometheus)
        print("Running run_container_only_comparison.py...")
        run_environment = os.environ.copy()
        run_environment["SECBENCH_REPLICATE"] = str(r)
        subprocess.run(
            [sys.executable, "run_container_only_comparison.py"],
            cwd=current_dir,
            env=run_environment,
            check=True,
        )
        
        # 2. Run other secbench experiment configs (exp_1s_all, exp_0.1s_all, exp_0.1s_2c)
        print("Running run_experiment.py...")
        subprocess.run(
            [sys.executable, "run_experiment.py"],
            cwd=current_dir,
            env=run_environment,
            check=True,
        )
        
        # 3. Backup the results with the current run suffix
        backup_run(r)
        
        print(f"\nRun {r} finished successfully and backed up.")

if __name__ == "__main__":
    main()
