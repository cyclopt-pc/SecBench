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

def run_bench(cwd_B, prom_name, cadvisor_name):
    """Child process function to execute SecBench monitor on target containers."""
    sys.path.append(parent_dir)
    from secbench import SecBench
    bm_inner = SecBench(interval=1.0, cwd=cwd_B, save_to_file=True)
    bm_inner.benchmark_targets(
        pids=[],
        containers=[prom_name, cadvisor_name],
        analysis_id=os.path.basename(os.path.normpath(cwd_B)),
    )

def main():
    client = docker.from_env()
    network_name = "prometheus_network"
    prom_name = "prometheus_test"
    cadvisor_name = "cadvisor_test"

    # Pre-cleanup
    for name in [prom_name, cadvisor_name]:
        try:
            c = client.containers.get(name)
            c.stop(timeout=2)
            c.remove()
        except Exception:
            pass
    try:
        net = client.networks.get(network_name)
        net.remove()
    except Exception:
        pass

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
"""
    config_path = os.path.join(current_dir, "prometheus.yml")
    with open(config_path, "w") as f:
        f.write(config_content)

    print("[Setup] Starting cAdvisor container...")
    volumes_cadvisor = {
        '/': {'bind': '/rootfs', 'mode': 'ro'},
        '/var/run': {'bind': '/var/run', 'mode': 'ro'},
        '/sys': {'bind': '/sys', 'mode': 'ro'},
        '/var/lib/docker': {'bind': '/var/lib/docker', 'mode': 'ro'},
        '/dev/disk': {'bind': '/dev/disk', 'mode': 'ro'},
    }
    
    try:
        cadvisor_container = client.containers.run(
            image="gcr.io/cadvisor/cadvisor:v0.47.0",
            volumes=volumes_cadvisor,
            network=network_name,
            name=cadvisor_name,
            privileged=True,
            devices=["/dev/kmsg:/dev/kmsg"],
            detach=True
        )
    except Exception as e:
        print(f"Failed to start cAdvisor: {e}")
        network.remove()
        try:
            os.remove(config_path)
        except:
            pass
        return

    print("[Setup] Starting Prometheus container...")
    volumes_prom = {
        config_path: {'bind': '/etc/prometheus/prometheus.yml', 'mode': 'ro'}
    }
    try:
        prom_container = client.containers.run(
            image="prom/prometheus:latest",
            volumes=volumes_prom,
            network=network_name,
            name=prom_name,
            detach=True
        )
    except Exception as e:
        print(f"Failed to start Prometheus: {e}")
        cadvisor_container.stop()
        cadvisor_container.remove()
        network.remove()
        try:
            os.remove(config_path)
        except:
            pass
        return

    print("Waiting 10 seconds for containers to initialize and scrape...")
    time.sleep(10)

    print("[Monitor] Launching SecBench to measure Prometheus + cAdvisor stack overhead...")
    cwd_B = os.path.join(current_dir, "results_prometheus_B")
    shutil.rmtree(cwd_B, ignore_errors=True)
    os.makedirs(cwd_B, exist_ok=True)

    try:
        bench_proc = multiprocessing.Process(
            target=run_bench,
            args=(cwd_B, prom_name, cadvisor_name)
        )
        bench_proc.start()
        print("Monitoring for 120 seconds...")
        time.sleep(120)
        print("[Monitor] Monitoring period finished.")
        bench_proc.terminate()
        bench_proc.join()
        
    except Exception as e:
        print(f"Error during monitoring: {e}")
    finally:
        print("[Cleanup] Stopping and removing containers...")
        try:
            prom_container.stop()
            prom_container.remove()
        except Exception:
            pass
        try:
            cadvisor_container.stop()
            cadvisor_container.remove()
        except Exception:
            pass
        try:
            network.remove()
        except Exception:
            pass
        try:
            os.remove(config_path)
        except Exception:
            pass

    # Read and parse metrics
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
        for row in reader:
            try:
                cpu_val = row.get("container_metrics_cpu_percent")
                mem_val = row.get("container_metrics_memory_current")
                if cpu_val and mem_val:
                    cpu_values.append(float(cpu_val))
                    rss_values.append(float(mem_val) / (1024 * 1024))
            except Exception:
                pass

    if cpu_values:
        print("\n" + "="*55)
        print("    PROMETHEUS + CADVISOR (1s SCRAPE) OVERHEAD REPORT")
        print("="*55)
        print(f"Average CPU: {sum(cpu_values)/len(cpu_values):.2f}%")
        print(f"Peak CPU:    {max(cpu_values):.2f}%")
        print(f"Average RAM: {sum(rss_values)/len(rss_values):.2f} MB")
        print(f"Peak RAM:    {max(rss_values):.2f} MB")
        print("="*55)

if __name__ == "__main__":
    main()
