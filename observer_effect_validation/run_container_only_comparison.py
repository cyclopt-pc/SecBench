import os
import sys
import time
import docker
import csv
import shutil
import multiprocessing

# Ensure parent directory is in sys.path to import SecBench
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from secbench import SecBench

def run_secbench_A(container_names, cwd, interval):
    sys.path.append(parent_dir)
    from secbench import SecBench
    print(f"[SecBench A] Starting monitor (interval={interval}s)...")
    bm_A = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_A.benchmark_hybrid(pids=[], containers=container_names)
    print("[SecBench A] Monitoring finished.")

def run_secbench_B(pids, containers, cwd, interval):
    sys.path.append(parent_dir)
    from secbench import SecBench
    bm_B = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_B.benchmark_hybrid(pids=pids, containers=containers)
    print("[SecBench B] Monitoring finished.")

def clean_containers(client, names):
    for name in names:
        try:
            c = client.containers.get(name)
            c.stop(timeout=2)
            c.remove()
        except docker.errors.NotFound:
            pass
        except Exception as e:
            print(f"[Cleanup] Error removing container {name}: {e}")

def run_secbench_test(duration=120, interval=1.0, folder_suffix="1s"):
    print("\n" + "="*50)
    print(f"      RUNNING SECBENCH CONTAINER-ONLY BENCHMARK ({interval}s)")
    print("="*50)
    client = docker.from_env()
    worker_names = [f"validation_worker_{i}" for i in range(1, 5)]
    cwd_A = os.path.join(current_dir, f"results_secbench_only_{folder_suffix}_A")
    cwd_B = os.path.join(current_dir, f"results_secbench_only_{folder_suffix}_B")
    
    shutil.rmtree(cwd_A, ignore_errors=True)
    shutil.rmtree(cwd_B, ignore_errors=True)
    os.makedirs(cwd_A, exist_ok=True)
    os.makedirs(cwd_B, exist_ok=True)

    # Pre-cleanup
    clean_containers(client, worker_names)

    # 1. Start 4 worker containers
    print("[Setup] Starting 4 workload worker containers...")
    volumes_worker = {os.path.join(current_dir, "worker.py"): {'bind': '/worker.py', 'mode': 'ro'}}
    for name in worker_names:
        client.containers.run(
            image="python:3.11-slim",
            command=["python", "/worker.py", str(duration + 20)],
            volumes=volumes_worker,
            name=name,
            detach=True
        )

    # 2. Start SecBench A (monitoring the 4 containers)
    secbench_A_proc = multiprocessing.Process(
        target=run_secbench_A,
        args=(worker_names, cwd_A, interval)
    )
    secbench_A_proc.start()
    secbench_A_pid = secbench_A_proc.pid
    time.sleep(1.5)

    # Get SecBench A child PIDs
    secbench_A_pids = [secbench_A_pid]
    try:
        proc = psutil_proc = psutil = __import__('psutil').Process(secbench_A_pid)
        for child in proc.children(recursive=True):
            secbench_A_pids.append(child.pid)
    except Exception:
        pass

    # 3. Start SecBench B (monitoring SecBench A overhead)
    secbench_B_proc = multiprocessing.Process(
        target=run_secbench_B,
        args=(secbench_A_pids, [], cwd_B, 1.0)
    )
    secbench_B_proc.start()

    print(f"Monitoring SecBench for {duration} seconds...")
    try:
        time.sleep(duration)
    finally:
        print("[Cleanup] Cleaning up SecBench test...")
        if secbench_B_proc.is_alive():
            secbench_B_proc.terminate()
            secbench_B_proc.join()
        if secbench_A_proc.is_alive():
            secbench_A_proc.terminate()
            secbench_A_proc.join()
        clean_containers(client, worker_names)

    # Parse SecBench B results
    csv_file = os.path.join(cwd_B, "results", "live_metrics.csv")
    if not os.path.exists(csv_file):
        return None

    cpu_values = []
    rss_values = []
    with open(csv_file, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        discard_rows = int(15.0 / 1.0)  # SecBench B always runs at 1.0s interval
        steady_rows = rows[discard_rows:]
        for row in steady_rows:
            try:
                cpu_val = row.get("cpu_percentages")
                mem_val = row.get("memory_values_rss")
                if cpu_val and mem_val:
                    cpu_values.append(float(cpu_val))
                    rss_values.append(float(mem_val) / (1024 * 1024))
            except:
                pass
    if cpu_values:
        return {"avg_cpu": sum(cpu_values)/len(cpu_values), "avg_rss": sum(rss_values)/len(rss_values)}
    return None

def run_prometheus_test(duration=120):
    print("\n" + "="*50)
    print("      RUNNING PROMETHEUS CONTAINER+HOST SYSTEM BENCHMARK")
    print("="*50)
    client = docker.from_env()
    network_name = "prometheus_network"
    prom_name = "prometheus_test"
    cadvisor_name = "cadvisor_test"
    ne_name = "node_exporter_test"
    worker_names = [f"validation_worker_{i}" for i in range(1, 5)]
    all_containers = [prom_name, cadvisor_name, ne_name] + worker_names
    
    cwd_B = os.path.join(current_dir, "results_prom_only_B")
    shutil.rmtree(cwd_B, ignore_errors=True)
    os.makedirs(cwd_B, exist_ok=True)

    # Pre-cleanup
    clean_containers(client, all_containers)
    try:
        net = client.networks.get(network_name)
        net.remove()
    except Exception:
        pass

    # Create bridge network
    print("[Setup] Creating network...")
    network = client.networks.create(network_name, driver="bridge")

    # Create prometheus.yml
    config_content = """global:
  scrape_interval: 1s
  evaluation_interval: 1s

scrape_configs:
  - job_name: 'cadvisor'
    static_configs:
      - targets: ['cadvisor_test:8080']
  - job_name: 'node-exporter'
    static_configs:
      - targets: ['node_exporter_test:9100']
"""
    config_path = os.path.join(current_dir, "prometheus_only.yml")
    with open(config_path, "w") as f:
        f.write(config_content)

    # 1. Start workload worker containers
    print("[Setup] Starting 4 workload worker containers...")
    volumes_worker = {os.path.join(current_dir, "worker.py"): {'bind': '/worker.py', 'mode': 'ro'}}
    for name in worker_names:
        client.containers.run(
            image="python:3.11-slim",
            command=["python", "/worker.py", str(duration + 20)],
            volumes=volumes_worker,
            name=name,
            detach=True
        )

    # 2. Start cAdvisor container (monitoring the 4 containers)
    print("[Setup] Starting cAdvisor container...")
    volumes_cadvisor = {
        '/': {'bind': '/rootfs', 'mode': 'ro'},
        '/var/run': {'bind': '/var/run', 'mode': 'ro'},
        '/sys': {'bind': '/sys', 'mode': 'ro'},
        '/var/lib/docker': {'bind': '/var/lib/docker', 'mode': 'ro'},
        '/dev/disk': {'bind': '/dev/disk', 'mode': 'ro'},
    }
    cadvisor_container = client.containers.run(
        image="gcr.io/cadvisor/cadvisor:v0.47.0",
        volumes=volumes_cadvisor,
        network=network_name,
        name=cadvisor_name,
        privileged=True,
        devices=["/dev/kmsg:/dev/kmsg"],
        detach=True
    )

    # 3. Start node-exporter container (monitoring global host system)
    print("[Setup] Starting node-exporter container...")
    volumes_ne = {
        '/proc': {'bind': '/host/proc', 'mode': 'ro'},
        '/sys': {'bind': '/host/sys', 'mode': 'ro'},
        '/': {'bind': '/rootfs', 'mode': 'ro'}
    }
    ne_container = client.containers.run(
        image="prom/node-exporter:latest",
        command=[
            "--path.procfs=/host/proc",
            "--path.sysfs=/host/sys",
            "--collector.filesystem.mount-points-exclude=^/(sys|proc|dev|host|etc)($|/)"
        ],
        volumes=volumes_ne,
        network=network_name,
        name=ne_name,
        detach=True
    )

    # 4. Start Prometheus container
    print("[Setup] Starting Prometheus container...")
    volumes_prom = {
        config_path: {'bind': '/etc/prometheus/prometheus.yml', 'mode': 'ro'}
    }
    prom_container = client.containers.run(
        image="prom/prometheus:latest",
        volumes=volumes_prom,
        network=network_name,
        name=prom_name,
        detach=True
    )

    print("Waiting 10 seconds for containers to initialize and scrape...")
    time.sleep(10)

    # 5. Start SecBench B (monitoring Prometheus + cAdvisor + node-exporter overhead)
    secbench_B_proc = multiprocessing.Process(
        target=run_secbench_B,
        args=([], [prom_name, cadvisor_name, ne_name], cwd_B, 1.0)
    )
    secbench_B_proc.start()

    print(f"Monitoring Prometheus stack for {duration} seconds...")
    try:
        time.sleep(duration)
    finally:
        print("[Cleanup] Cleaning up Prometheus test...")
        if secbench_B_proc.is_alive():
            secbench_B_proc.terminate()
            secbench_B_proc.join()
        try:
            prom_container.stop()
            prom_container.remove()
        except: pass
        try:
            cadvisor_container.stop()
            cadvisor_container.remove()
        except: pass
        try:
            ne_container.stop()
            ne_container.remove()
        except: pass
        clean_containers(client, worker_names)
        try:
            network.remove()
        except: pass
        try:
            os.remove(config_path)
        except: pass

    # Parse results
    csv_file = os.path.join(cwd_B, "results", "live_metrics.csv")
    if not os.path.exists(csv_file):
        return None

    cpu_values = []
    rss_values = []
    with open(csv_file, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        steady_rows = rows[15:] # Discard first 15s
        for row in steady_rows:
            try:
                cpu_val = row.get("cpu_percentages")
                mem_val = row.get("memory_values_rss")
                if cpu_val and mem_val:
                    cpu_values.append(float(cpu_val))
                    rss_values.append(float(mem_val) / (1024 * 1024))
            except:
                pass
    if cpu_values:
        return {"avg_cpu": sum(cpu_values)/len(cpu_values), "avg_rss": sum(rss_values)/len(rss_values)}
    return None

def main():
    duration = 120
    
    secbench_1s_res = run_secbench_test(duration=duration, interval=1.0, folder_suffix="1s")
    secbench_01s_res = run_secbench_test(duration=duration, interval=0.1, folder_suffix="0.1s")
    prom_res = run_prometheus_test(duration=duration)

    print("\n" + "="*75)
    print("    CONTAINER+SYSTEM MONITORING (4 CONTAINERS + HOST) OVERHEAD REPORT")
    print("="*75)
    print(f"{'Monitoring Solution':<38} | {'Avg CPU (%)':<11} | {'Avg RAM (MB)':<12}")
    print("-"*75)
    
    if secbench_1s_res:
        print(f"{'SecBench (Container-Only 1.0s)':<38} | {secbench_1s_res['avg_cpu']:10.2f}% | {secbench_1s_res['avg_rss']:10.2f} MB")
    else:
        print(f"{'SecBench (Container-Only 1.0s)':<38} | {'Failed':<11} | {'-':<12}")

    if secbench_01s_res:
        print(f"{'SecBench (Container-Only 0.1s)':<38} | {secbench_01s_res['avg_cpu']:10.2f}% | {secbench_01s_res['avg_rss']:10.2f} MB")
    else:
        print(f"{'SecBench (Container-Only 0.1s)':<38} | {'Failed':<11} | {'-':<12}")
        
    if prom_res:
        print(f"{'Prometheus + cAdvisor + Node-Exporter':<38} | {prom_res['avg_cpu']:10.2f}% | {prom_res['avg_rss']:10.2f} MB")
    else:
        print(f"{'Prometheus + cAdvisor + Node-Exporter':<38} | {'Failed':<11} | {'-':<12}")
    print("="*75)

if __name__ == "__main__":
    main()
