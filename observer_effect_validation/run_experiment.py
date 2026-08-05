import sys
import os
import time
import subprocess
import multiprocessing
import csv
import docker
import psutil
import shutil

# Ensure parent directory is in sys.path to import SecBench
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from secbench import SecBench

def run_secbench_A(pids, container_names, cwd, interval):
    """Target function for SecBench A running in a separate process."""
    sys.path.append(parent_dir)
    from secbench import SecBench
    print(f"[SecBench A] Starting monitor (interval={interval}s)...")
    bm_A = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_A.benchmark_hybrid(pids=pids, containers=container_names)
    print("[SecBench A] Monitoring finished.")

def run_secbench_B(pids, cwd, interval):
    """Target function for SecBench B running in a separate process."""
    sys.path.append(parent_dir)
    from secbench import SecBench
    print(f"[SecBench B] Starting monitor (interval={interval}s)...")
    bm_B = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_B.benchmark_hybrid(pids=pids)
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
    for name in container_names:
        try:
            client.containers.run(
                image="python:3.11-slim",
                command=["python", "/worker.py", str(duration + 10)],
                volumes=volumes,
                name=name,
                detach=True
            )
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
        
        pids_to_monitor = [host_pid]
        try:
            parent_proc = psutil.Process(host_pid)
            for child in parent_proc.children(recursive=True):
                pids_to_monitor.append(child.pid)
        except psutil.NoSuchProcess:
            print("Host process exited prematurely.")
            clean_containers(client, container_names)
            return None
        print(f"[Host] PIDs to monitor: {pids_to_monitor}")

    # 3. Start SecBench A
    secbench_A_proc = multiprocessing.Process(
        target=run_secbench_A,
        args=(pids_to_monitor, container_names, cwd_A, interval)
    )
    secbench_A_proc.start()
    secbench_A_pid = secbench_A_proc.pid
    time.sleep(1.5)

    # Collect SecBench A main and child processes
    secbench_A_pids = [secbench_A_pid]
    try:
        proc = psutil.Process(secbench_A_pid)
        for child in proc.children(recursive=True):
            secbench_A_pids.append(child.pid)
    except psutil.NoSuchProcess:
        print("SecBench A exited prematurely.")
        clean_containers(client, container_names)
        if host_proc:
            host_proc.terminate()
        return None
    print(f"[Monitor] SecBench A PIDs: {secbench_A_pids}")

    # 4. Start SecBench B (monitor SecBench A)
    secbench_B_proc = multiprocessing.Process(
        target=run_secbench_B,
        args=(secbench_A_pids, cwd_B, interval)
    )
    secbench_B_proc.start()

    # 5. Sleep for the duration of the experiment
    print(f"Running test for {duration} seconds...")
    try:
        time.sleep(duration)
    except KeyboardInterrupt:
        print("\nTest interrupted.")
    finally:
        # Cleanup
        print("[Cleanup] Stopping processes and containers...")
        if 'secbench_B_proc' in locals() and secbench_B_proc.is_alive():
            secbench_B_proc.terminate()
            secbench_B_proc.join()
        if 'secbench_A_proc' in locals() and secbench_A_proc.is_alive():
            secbench_A_proc.terminate()
            secbench_A_proc.join()
        if host_proc:
            host_proc.terminate()
            host_proc.wait()
        clean_containers(client, container_names)

    # 6. Parse results from CSV
    csv_file = os.path.join(cwd_B, "results", "live_metrics.csv")
    if not os.path.exists(csv_file):
        print(f"Error: Metrics file not found at {csv_file}")
        return None

    cpu_values = []
    rss_values = []
    with open(csv_file, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                cpu_val = row.get("cpu_percentages")
                mem_val = row.get("memory_values_rss")
                if cpu_val and mem_val:
                    cpu_values.append(float(cpu_val))
                    rss_values.append(float(mem_val) / (1024 * 1024))
            except Exception:
                pass

    if cpu_values:
        return {
            "avg_cpu": sum(cpu_values) / len(cpu_values),
            "max_cpu": max(cpu_values),
            "avg_rss": sum(rss_values) / len(rss_values),
            "max_rss": max(rss_values)
        }
    return None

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
