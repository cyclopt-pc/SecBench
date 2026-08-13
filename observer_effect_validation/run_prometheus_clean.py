import os
import sys
import time
import shutil
import psutil
import subprocess
import docker

current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

def clean_containers(client, names):
    for name in names:
        try:
            c = client.containers.get(name)
            c.stop(timeout=2)
            c.remove()
            print(f"[Docker Cleanup] Stopped and removed container {name}")
        except docker.errors.NotFound:
            pass
        except Exception as e:
            print(f"[Docker Cleanup] Error removing container {name}: {e}")

def run_prometheus_run(run_idx, duration=120):
    print("\n" + "="*80)
    print(f"               RUNNING PROMETHEUS EXPERIMENT RUN {run_idx} / 6")
    print("="*80)
    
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
    
    # Docker pre-cleanup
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
        
    # Start worker containers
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
        
    # Start cAdvisor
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
    
    # Start node-exporter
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
    
    # Start Prometheus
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
    
    # Start SecBench B
    from secbench import SecBench
    bm_B = SecBench(interval=1.0, cwd=cwd_B, save_to_file=True)
    
    def run_targets():
        bm_B.benchmark_targets(
            pids=[],
            containers=[prom_name, cadvisor_name, ne_name],
            analysis_id=os.path.basename(os.path.normpath(cwd_B)),
        )
        
    import multiprocessing
    secbench_proc = multiprocessing.Process(target=run_targets)
    secbench_proc.start()
    
    print(f"Monitoring Prometheus stack for {duration} seconds...")
    try:
        time.sleep(duration)
    finally:
        print("[Cleanup] Terminating SecBench process and cleaning up containers...")
        secbench_proc.terminate()
        secbench_proc.join()
        
        # Stop and remove containers
        clean_containers(client, all_containers)
        try:
            network.remove()
        except Exception:
            pass
        try:
            os.remove(config_path)
        except Exception:
            pass
            
    # Copy results to run folder
    dst_folder = os.path.join(current_dir, f"results_prom_only_B_run{run_idx}")
    shutil.rmtree(dst_folder, ignore_errors=True)
    shutil.copytree(cwd_B, dst_folder)
    print(f"Saved Run {run_idx} to results_prom_only_B_run{run_idx}")

def main():
    if len(sys.argv) > 2 and sys.argv[1] == "--single":
        run_idx = int(sys.argv[2])
        run_prometheus_run(run_idx)
    else:
        # Default behavior: run 2 to 6
        for r in range(2, 7):
            run_prometheus_run(r)

if __name__ == "__main__":
    main()
