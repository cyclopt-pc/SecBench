import os
import sys
import time
import docker
import shutil
import multiprocessing

# Ensure parent directory is in sys.path to import SecBench
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from secbench import SecBench
from experiment_utils import (
    CADVISOR_IMAGE,
    NODE_EXPORTER_IMAGE,
    PROMETHEUS_IMAGE,
    WORKER_IMAGE,
    read_metric_means,
    validate_columns,
    write_run_metadata,
    write_validation,
)

def run_secbench_A(container_names, cwd, interval, duration):
    sys.path.append(parent_dir)
    from secbench import SecBench
    print(f"[SecBench A] Starting monitor (interval={interval}s)...")
    bm_A = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_A.benchmark_targets(
        pids=[],
        containers=container_names,
        duration=duration,
        analysis_id=os.path.basename(os.path.normpath(cwd)),
    )
    print("[SecBench A] Monitoring finished.")

def run_secbench_B(pids, containers, cwd, interval, duration):
    sys.path.append(parent_dir)
    from secbench import SecBench
    bm_B = SecBench(interval=interval, cwd=cwd, save_to_file=True)
    bm_B.benchmark_targets(
        pids=pids,
        containers=containers,
        duration=duration,
        analysis_id=os.path.basename(os.path.normpath(cwd)),
    )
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
    worker_containers = []
    for name in worker_names:
        worker_containers.append(client.containers.run(
            image=WORKER_IMAGE,
            command=["python", "/worker.py", str(duration + 20)],
            volumes=volumes_worker,
            name=name,
            detach=True
        ))

    # 2. Start SecBench A (monitoring the 4 containers)
    secbench_A_proc = multiprocessing.Process(
        target=run_secbench_A,
        args=(worker_names, cwd_A, interval, duration + 5)
    )
    secbench_A_proc.start()
    secbench_A_pid = secbench_A_proc.pid
    time.sleep(1.5)

    # B receives only A's independent root. SecBench discovers descendants.
    secbench_A_pids = [secbench_A_pid]

    replicate = int(os.getenv("SECBENCH_REPLICATE", "0"))
    common_config = {
        "replicate": replicate,
        "duration_seconds": duration,
        "warmup_seconds": 15.0,
        "workload": "four_container_workers",
        "worker_containers": 4,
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

    # 3. Start SecBench B (monitoring SecBench A overhead)
    secbench_B_proc = multiprocessing.Process(
        target=run_secbench_B,
        args=(secbench_A_pids, [], cwd_B, 1.0, duration)
    )
    secbench_B_proc.start()

    print(f"Monitoring SecBench for {duration} seconds...")
    try:
        secbench_B_proc.join(duration + 20)
        secbench_A_proc.join(20)
        if secbench_B_proc.is_alive() or secbench_A_proc.is_alive():
            raise RuntimeError("SecBench monitor did not finish within its shutdown allowance")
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
    csv_file = os.path.join(
        cwd_B,
        f"results-{os.path.basename(os.path.normpath(cwd_B))}",
        f"live_metrics-{os.path.basename(os.path.normpath(cwd_B))}.csv",
    )
    if not os.path.exists(csv_file):
        return None

    csv_file_A = os.path.join(
        cwd_A,
        f"results-{os.path.basename(os.path.normpath(cwd_A))}",
        f"live_metrics-{os.path.basename(os.path.normpath(cwd_A))}.csv",
    )
    validate_columns(
        csv_file_A,
        required=("container_metrics_memory_current",),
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
    worker_containers = []
    for name in worker_names:
        worker_containers.append(client.containers.run(
            image=WORKER_IMAGE,
            command=["python", "/worker.py", str(duration + 20)],
            volumes=volumes_worker,
            name=name,
            detach=True
        ))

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
        image=CADVISOR_IMAGE,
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
        image=NODE_EXPORTER_IMAGE,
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
        image=PROMETHEUS_IMAGE,
        volumes=volumes_prom,
        network=network_name,
        name=prom_name,
        detach=True
    )

    replicate = int(os.getenv("SECBENCH_REPLICATE", "0"))
    write_run_metadata(
        cwd_B,
        parent_dir,
        {
            "replicate": replicate,
            "role": "B",
            "duration_seconds": duration,
            "warmup_seconds": 15.0,
            "sampling_interval_seconds": 1.0,
            "ram_accounting": "cgroup_v2_memory.current",
            "monitoring_stack": [prom_name, cadvisor_name, ne_name],
            "worker_containers": 4,
        },
        [prom_container, cadvisor_container, ne_container, *worker_containers],
    )

    print("Waiting 10 seconds for containers to initialize and scrape...")
    time.sleep(10)

    # 5. Start SecBench B (monitoring Prometheus + cAdvisor + node-exporter overhead)
    secbench_B_proc = multiprocessing.Process(
        target=run_secbench_B,
        args=([], [prom_name, cadvisor_name, ne_name], cwd_B, 1.0, duration)
    )
    secbench_B_proc.start()

    print(f"Monitoring Prometheus stack for {duration} seconds...")
    try:
        secbench_B_proc.join(duration + 20)
        if secbench_B_proc.is_alive():
            raise RuntimeError("Prometheus observer did not finish within its shutdown allowance")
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
    csv_file = os.path.join(
        cwd_B,
        f"results-{os.path.basename(os.path.normpath(cwd_B))}",
        f"live_metrics-{os.path.basename(os.path.normpath(cwd_B))}.csv",
    )
    if not os.path.exists(csv_file):
        return None

    validate_columns(
        csv_file,
        forbidden=(
            "container_metrics_memory_vms",
            "container_metrics_memory_rss",
            "container_metrics_memory_cache",
        ),
    )
    validation = read_metric_means(csv_file, source="container")
    write_validation(cwd_B, validation)
    return {
        "avg_cpu": validation["avg_cpu"],
        "avg_rss": validation["avg_ram_mb"],
    }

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
