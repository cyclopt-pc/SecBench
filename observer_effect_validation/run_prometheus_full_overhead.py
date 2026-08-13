import os
import sys
import time
import docker
import csv
import shutil
import subprocess
import psutil
import multiprocessing

# Ensure parent directory is in sys.path to import SecBench
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.append(parent_dir)

from secbench import SecBench

def run_bench(cwd_B, prom_name, cadvisor_name, pe_name, ne_name):
    """Child process function to execute SecBench monitor on Prometheus stack containers."""
    sys.path.append(parent_dir)
    from secbench import SecBench
    bm_inner = SecBench(interval=1.0, cwd=cwd_B, save_to_file=True)
    bm_inner.benchmark_targets(
        pids=[],
        containers=[prom_name, cadvisor_name, pe_name, ne_name],
        analysis_id=os.path.basename(os.path.normpath(cwd_B)),
    )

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

def main():
    client = docker.from_env()
    network_name = "prometheus_network"
    prom_name = "prometheus_test"
    cadvisor_name = "cadvisor_test"
    pe_name = "process_exporter_test"
    ne_name = "node_exporter_test"
    
    worker_names = [f"validation_worker_{i}" for i in range(1, 5)]
    all_containers = [prom_name, cadvisor_name, pe_name, ne_name] + worker_names

    # Pre-cleanup
    clean_containers(client, all_containers)
    try:
        net = client.networks.get(network_name)
        net.remove()
    except Exception:
        pass

    duration = 120

    # Create bridge network
    print("[Setup] Creating docker network...")
    network = client.networks.create(network_name, driver="bridge")

    # Create prometheus.yml config file
    config_content = """global:
  scrape_interval: 1s
  evaluation_interval: 1s

scrape_configs:
  - job_name: 'cadvisor'
    static_configs:
      - targets: ['cadvisor_test:8080']
  - job_name: 'process-exporter'
    static_configs:
      - targets: ['process_exporter_test:9256']
  - job_name: 'node-exporter'
    static_configs:
      - targets: ['node_exporter_test:9100']
"""
    config_path = os.path.join(current_dir, "prometheus_full.yml")
    with open(config_path, "w") as f:
        f.write(config_content)

    # Create process-exporter.yml config file
    pe_config_content = """process_names:
  - name: "{{.Comm}}"
    cmdline:
      - python
"""
    pe_config_path = os.path.join(current_dir, "process_exporter.yml")
    with open(pe_config_path, "w") as f:
        f.write(pe_config_content)

    # 1. Start the 4 worker containers (workload)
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

    # 2. Start the host app (spawns 10 children)
    print("[Setup] Starting host app (11 PIDs)...")
    host_app_path = os.path.join(current_dir, "host_app.py")
    host_proc = subprocess.Popen([sys.executable, host_app_path, str(duration + 20)])
    time.sleep(1.5)

    # 3. Start cAdvisor container (monitoring the 4 workload containers)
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

    # 4. Start process-exporter container (monitoring the host processes)
    print("[Setup] Starting process-exporter container...")
    volumes_pe = {
        '/proc': {'bind': '/host/proc', 'mode': 'ro'},
        pe_config_path: {'bind': '/config/all.yaml', 'mode': 'ro'}
    }
    pe_container = client.containers.run(
        image="ncabatoff/process-exporter:latest",
        command=["--procfs", "/host/proc", "-config.file", "/config/all.yaml"],
        volumes=volumes_pe,
        network=network_name,
        name=pe_name,
        privileged=True,
        detach=True
    )

    # 5. Start node-exporter container (monitoring global host metrics)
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

    # 6. Start Prometheus container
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

    print("[Monitor] Launching SecBench to measure Prometheus stack total overhead...")
    cwd_B = os.path.join(current_dir, "results_prometheus_full_B")
    shutil.rmtree(cwd_B, ignore_errors=True)
    os.makedirs(cwd_B, exist_ok=True)

    try:
        bench_proc = multiprocessing.Process(
            target=run_bench,
            args=(cwd_B, prom_name, cadvisor_name, pe_name, ne_name)
        )
        bench_proc.start()
        print(f"Monitoring for {duration} seconds...")
        time.sleep(duration)
        print("[Monitor] Monitoring period finished.")
        bench_proc.terminate()
        bench_proc.join()
        
    except Exception as e:
        print(f"Error during monitoring: {e}")
    finally:
        print("[Cleanup] Stopping and removing containers/processes...")
        try:
            host_proc.terminate()
            host_proc.wait()
        except Exception:
            pass
        clean_containers(client, all_containers)
        try:
            network.remove()
        except Exception:
            pass
        try:
            os.remove(config_path)
            os.remove(pe_config_path)
        except Exception:
            pass

    # Read and parse metrics (excluding first 15 seconds warm-up)
    csv_file = os.path.join(
        cwd_B,
        f"results-{os.path.basename(os.path.normpath(cwd_B))}",
        f"live_metrics-{os.path.basename(os.path.normpath(cwd_B))}.csv",
    )
    if not os.path.exists(csv_file):
        print(f"Error: Metrics file not found at {csv_file}")
        return

    cpu_values = []
    rss_values = []
    with open(csv_file, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        # Discard first 15 seconds (15 rows at 1.0s interval)
        steady_rows = rows[15:]
        for row in steady_rows:
            try:
                cpu_val = row.get("container_metrics_cpu_percent")
                mem_val = row.get("container_metrics_memory_current")
                if cpu_val and mem_val:
                    cpu_values.append(float(cpu_val))
                    rss_values.append(float(mem_val) / (1024 * 1024))
            except Exception:
                pass

    if cpu_values:
        print("\n" + "="*65)
        print("    PROMETHEUS + CADVISOR + PROCESS-EXPORTER + NODE-EXPORTER REPORT")
        print("="*65)
        print(f"Average CPU: {sum(cpu_values)/len(cpu_values):.2f}%")
        print(f"Peak CPU:    {max(cpu_values):.2f}%")
        print(f"Average RAM: {sum(rss_values)/len(rss_values):.2f} MB")
        print(f"Peak RAM:    {max(rss_values):.2f} MB")
        print("="*65)

if __name__ == "__main__":
    main()
