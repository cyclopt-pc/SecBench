import os
import sys

# Ensure repository root is in python path
repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from secbench import SecBench

def main():
    print("==================================================================")
    print("Launching SecBench Sandbox Experiment (Google gVisor / runsc)...")
    print("==================================================================")

    cwd_dir = os.path.join(repo_root, "example_1", "app")

    bm = SecBench(
        interval=0.1,                           # Sub-second sampling rate
        cwd=cwd_dir,                            # Workspace for the experiment
        ishost=True,                            # Orchestrating from host
        execution_environment="docker-gvisor",  # Google gVisor isolation
        root_folder_path=repo_root,             # Docker build context root
        process_timeout=3800,                   # Hard kill limit (seconds)
        process_warning_timeout=1200,            # Warning threshold (seconds)
        cpu_limit=4,                            # CPUs allocated to the container
        mem_limit="8g",                         # Memory limit (e.g. "4g", "8g", "16g")
        save_to_file=True,                      # Flush live metrics to container_metrics.csv
        streaming_mode=True,                   # Publish metrics to an AMQP queue in real-time
    )

    run_success, dockerfile_path, results_folder_path, container_logs, container_metrics = bm.benchmark_script_docker(
        analysis_id="exp-1",
        language="python",
        language_version="3.9@sha256:da5aee29682d12a6649f51c8d6f15b87deb3e6c524b923c41d0cb3304d07c913",
        main_script="main.py",
        requirements_file="requirements.txt",
    )

    print("\n======================= Experiment Results =======================")
    print(f"Execution Success: {run_success}")
    print(f"Generated Dockerfile: {dockerfile_path}")
    print(f"Results Directory: {results_folder_path}")
    print("\nContainer Output:")
    print("------------------------------------------------------------------")
    print(container_logs if container_logs else "No logs found.")
    print("------------------------------------------------------------------")

    statistics_path = os.path.join(results_folder_path, "statistics-exp-1.json")
    if os.path.exists(statistics_path):
        print(f"\nStatistics JSON generated at: {statistics_path}")
    else:
        print("\nNo statistics JSON was generated.")

if __name__ == "__main__":
    main()
