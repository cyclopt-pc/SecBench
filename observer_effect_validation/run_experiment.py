import sys
import os
import time
import subprocess
import multiprocessing
import docker
import shutil

# Ensure parent directory is in sys.path to import SecBench
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from secbench import SecBench
from experiment_utils import (
    WORKER_IMAGE,
    read_metric_means,
    validate_columns,
    write_run_metadata,
    write_validation,
)

def run_secbench_A(pids, container_names, cwd, interval, duration):
    """Target function for SecBench A running in a separate process."""
    sys.path.append(parent_dir)
    from secbench import SecBench
    print(f"[SecBench A] Starting monitor (interval={interval}s)...")
    bm_A = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_A.benchmark_targets(
        pids=pids,
        containers=container_names,
        duration=duration,
        analysis_id=os.path.basename(os.path.normpath(cwd)),
    )
    print("[SecBench A] Monitoring finished.")

def run_secbench_B(pids, cwd, interval, duration):
    """Target function for SecBench B running in a separate process."""
    sys.path.append(parent_dir)
    from secbench import SecBench
    print(f"[SecBench B] Starting monitor (interval={interval}s)...")
    bm_B = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_B.benchmark_targets(
        pids=pids,
        duration=duration,
        analysis_id=os.path.basename(os.path.normpath(cwd)),
    )
    print("[SecBench B] Monitoring finished.")

def clean_containers(client, container_names):
    """Clean up and remove worker containers."""
    for name in container_names:
        try:
            container = client.containers.get(name)
            print(f"[Cleanup] Stopping and removing container: {name}")
            container.stop(timeout=2)
            container.remove()
        except docker.errors.NotFound:
            pass
        except Exception as e:
            print(f"[Cleanup] Error removing {name}: {e}")

def run_single_test(test_name, interval, num_containers, monitor_host, duration=60):
    print(f"\n=== Running {test_name} ===")
    print(f"Config: interval={interval}s | containers={num_containers} | monitor_host={monitor_host} | duration={duration}s")
    
    container_names = [f"validation_worker_{i}" for i in range(1, num_containers + 1)]
    client = docker.from_env()

    # Pre-cleanup
    clean_containers(client, container_names)

    # Directories
    cwd_A = os.path.join(current_dir, f"results_{test_name}_A")
    cwd_B = os.path.join(current_dir, f"results_{test_name}_B")
    
    # Delete old directories if they exist
    shutil.rmtree(cwd_A, ignore_errors=True)
    shutil.rmtree(cwd_B, ignore_errors=True)
    os.makedirs(cwd_A, exist_ok=True)
    os.makedirs(cwd_B, exist_ok=True)

    # 1. Start worker containers
    volumes = {os.path.join(current_dir, "worker.py"): {'bind': '/worker.py', 'mode': 'ro'}}
    worker_containers = []
    for name in container_names:
        try:
            worker_containers.append(client.containers.run(
                image=WORKER_IMAGE,
                command=["python", "/worker.py", str(duration + 10)],
                volumes=volumes,
                name=name,
                detach=True
            ))
            print(f"Container {name} started.")
        except Exception as e:
            print(f"Failed to start container {name}: {e}")
            clean_containers(client, container_names)
            return None

    # 2. Start host app (if requested)
    host_proc = None
    pids_to_monitor = []
    if monitor_host:
        print("[Host] Launching Host App (spawning 10 children)...")
        host_app_path = os.path.join(current_dir, "host_app.py")
        host_proc = subprocess.Popen([sys.executable, host_app_path, str(duration + 10)])
        host_pid = host_proc.pid
        time.sleep(1.5)
        
        # Pass only the independent root. SecBench discovers its descendants.
        pids_to_monitor = [host_pid]
        print(f"[Host] Independent root PID to monitor: {host_pid}")

    # 3. Start SecBench A
    secbench_A_proc = multiprocessing.Process(
        target=run_secbench_A,
        args=(pids_to_monitor, container_names, cwd_A, interval, duration + 5)
    )
    secbench_A_proc.start()
    secbench_A_pid = secbench_A_proc.pid
    time.sleep(1.5)

    # B receives only A's independent root and recursively discovers its children.
    secbench_A_pids = [secbench_A_pid]
    print(f"[Monitor] SecBench A independent root PID: {secbench_A_pid}")

    replicate = int(os.getenv("SECBENCH_REPLICATE", "0"))
    common_config = {
        "replicate": replicate,
        "duration_seconds": duration,
        "warmup_seconds": 15.0,
        "workload": test_name,
        "worker_containers": num_containers,
        "host_root_processes": 1 if monitor_host else 0,
        "host_descendants": 10 if monitor_host else 0,
    }
    write_run_metadata(
        cwd_A,
        parent_dir,
        {**common_config, "role": "A", "sampling_interval_seconds": interval},
        worker_containers,
    )
    write_run_metadata(
        cwd_B,
        parent_dir,
        {**common_config, "role": "B", "sampling_interval_seconds": 1.0,
         "ram_accounting": "process_tree_rss"},
    )

    # 4. Start SecBench B (monitor SecBench A)
    secbench_B_proc = multiprocessing.Process(
        target=run_secbench_B,
        args=(secbench_A_pids, cwd_B, 1.0, duration)
    )
    secbench_B_proc.start()

    # 5. Wait for bounded monitors to flush and finish.
    print(f"Running test for {duration} seconds...")
    try:
        secbench_B_proc.join(duration + 20)
        secbench_A_proc.join(20)
        if secbench_B_proc.is_alive() or secbench_A_proc.is_alive():
            raise RuntimeError("SecBench monitor did not finish within its shutdown allowance")
    except KeyboardInterrupt:
        print("\nTest interrupted.")
    finally:
        # Cleanup
        print("[Cleanup] Stopping processes and containers...")
        if secbench_B_proc.is_alive():
            secbench_B_proc.terminate()
            secbench_B_proc.join()
        if secbench_A_proc.is_alive():
            secbench_A_proc.terminate()
            secbench_A_proc.join()
        if host_proc:
            host_proc.terminate()
            host_proc.wait()
        clean_containers(client, container_names)

    # 6. Parse results from CSV
    csv_file = os.path.join(
        cwd_B,
        f"results-{os.path.basename(os.path.normpath(cwd_B))}",
        f"live_metrics-{os.path.basename(os.path.normpath(cwd_B))}.csv",
    )
    if not os.path.exists(csv_file):
        print(f"Error: Metrics file not found at {csv_file}")
        return None

    csv_file_A = os.path.join(
        cwd_A,
        f"results-{os.path.basename(os.path.normpath(cwd_A))}",
        f"live_metrics-{os.path.basename(os.path.normpath(cwd_A))}.csv",
    )
    required_A = ["container_metrics_memory_current"]
    if monitor_host:
        required_A.extend([
            "memory_values_pss",
            "aggregated_metrics_memory_total_estimate",
        ])
    validate_columns(
        csv_file_A,
        required=required_A,
        forbidden=(
            "container_metrics_memory_vms",
            "container_metrics_memory_rss",
            "container_metrics_memory_cache",
        ),
    )
    validation_A = read_metric_means(csv_file_A, source="container")
    validation_B = read_metric_means(csv_file, source="process")
    write_validation(cwd_A, validation_A)
    write_validation(cwd_B, validation_B)
    return {
        "avg_cpu": validation_B["avg_cpu"],
        "avg_rss": validation_B["avg_ram_mb"],
    }

def main():
    duration = 120 # 120 seconds each is plenty to get a stable average
    results = {}

    # Experiment 1: 1sec interval, all targets (4 containers + 11 PIDs)
    results["exp_1s_all"] = run_single_test(
        test_name="exp_1s_all",
        interval=1.0,
        num_containers=4,
        monitor_host=True,
        duration=duration
    )

    # Experiment 2: 0.1sec interval, all targets (4 containers + 11 PIDs)
    results["exp_0.1s_all"] = run_single_test(
        test_name="exp_0.1s_all",
        interval=0.1,
        num_containers=4,
        monitor_host=True,
        duration=duration
    )

    # Experiment 3: 0.1sec interval, 2 containers only (no host PIDs)
    results["exp_0.1s_2c"] = run_single_test(
        test_name="exp_0.1s_2c",
        interval=0.1,
        num_containers=2,
        monitor_host=False,
        duration=duration
    )

    # Print final comparison table
    print("\n" + "="*70)
    print("               SEC-BENCH OVERHEAD COMPARISON REPORT")
    print("="*70)
    print(f"{'Experiment Configuration':<35} | {'Avg CPU (%)':<11} | {'Avg RAM (MB)':<12}")
    print("-"*70)
    
    config_labels = {
        "exp_1s_all": "1.0s Interval (4 Cont + 11 PIDs)",
        "exp_0.1s_all": "0.1s Interval (4 Cont + 11 PIDs)",
        "exp_0.1s_2c": "0.1s Interval (2 Cont Only)"
    }
    
    for key, val in results.items():
        if val:
            label = config_labels.get(key, key)
            print(f"{label:<35} | {val['avg_cpu']:10.2f}% | {val['avg_rss']:10.2f} MB")
        else:
            print(f"{config_labels.get(key, key):<35} | {'Failed':<11} | {'Failed':<12}")
    print("="*70)

if __name__ == "__main__":
    main()
