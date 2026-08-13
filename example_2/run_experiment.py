import os
import sys
import time
import subprocess
import docker

# Ensure repository root is in python path
repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from secbench import SecBench

def main():
    print("==================================================================")
    print("Launching SecBench Combined-Target Experiment (Host & Multi-Container)...")
    print("==================================================================")

    client = docker.from_env()

    # Clean up old containers if they exist
    worker_names = ["worker-1", "worker-2", "worker-3"]
    for name in worker_names:
        try:
            c = client.containers.get(name)
            print(f"Cleaning up pre-existing container: {name}")
            c.remove(force=True)
        except Exception:
            pass

    # Start 3 background worker containers running CPU loops
    workers = []
    print("\nStarting 3 background worker containers...")
    # Write the script as a proper Python file — inline while-loop with semicolons is a syntax error
    # Continuously find primes — non-converging, real CPU work, O(1) memory
    # No sleep — container fully saturates its CPU quota for visible telemetry
    cmd = ["python3", "-c",
           "import time\n"
           "def is_prime(n):\n"
           "  if n < 2: return False\n"
           "  for i in range(2, int(n**0.5)+1):\n"
           "    if n % i == 0: return False\n"
           "  return True\n"
           "start = time.time()\n"
           "mem_hog = []\n"
           "prime_n = 2\n"
           "last_alloc = 0.0\n"
           "while True:\n"
           "  elapsed = time.time() - start\n"
           "  if elapsed >= 180: break\n"
           "  if elapsed < 60:\n"
           "    time.sleep(1.0)\n"
           "  elif elapsed < 120:\n"
           "    is_prime(prime_n)\n"
           "    prime_n = prime_n + 1 if prime_n < 50000 else 2\n"
           "  else:\n"
           "    now = time.time()\n"
           "    if now - last_alloc >= 1.0:\n"
           "      mem_hog.append(bytearray(6 * 1024 * 1024))\n"
           "      last_alloc = now\n"
           "    is_prime(prime_n)\n"
           "    prime_n = prime_n + 1 if prime_n < 50000 else 2\n"]
    for i, name in enumerate(worker_names, 1):
        try:
            c = client.containers.run(
                "python@sha256:2d97f6910b16bd338d3060f261f53f144965f755599aab1acda1e13cf1731b1b",
                cmd,
                name=name,
                nano_cpus=int(0.5 * 1e9),  # Limit to 50% of 1 CPU core
                mem_limit="512m",          # Limit to 512MB RAM
                detach=True
            )
            workers.append(c)
            print(f"Started worker container: {name} (ID: {c.short_id})")
        except Exception as e:
            print(f"Failed to start worker container {name}: {e}")
            # Clean up what was started
            for w in workers:
                w.remove(force=True)
            sys.exit(1)

    # Spawn the orchestrator process on the host
    main_script_path = os.path.join(repo_root, "example_2", "app", "main.py")
    print(f"\nSpawning host orchestrator process: {main_script_path}")
    orchestrator = subprocess.Popen([sys.executable, main_script_path])
    orchestrator_pid = orchestrator.pid
    print(f"Orchestrator spawned with PID: {orchestrator_pid}")

    # Set up SecBench Combined-Target monitoring
    cwd_dir = os.path.join(repo_root, "example_2", "app")
    os.makedirs(cwd_dir, exist_ok=True)
    os.environ["QUEUE_NAME"] = "exp_2" # Set default queue name

    bm = SecBench(
        interval=0.1,          # 100ms sampling rate
        cwd=cwd_dir,
        ishost=True,
        save_to_file=True,
        streaming_mode=True,   # Stream to AMQP queue 'exp_2'
    )

    print("\nStarting SecBench Combined-Target monitoring loop...")
    try:
        bm.benchmark_targets(
            pids=[orchestrator_pid],
            containers=workers,
            analysis_id="exp-2",
        )
    except KeyboardInterrupt:
        print("\nMonitoring interrupted by user.")
    finally:
        # Ensure the orchestrator process has exited
        if orchestrator.poll() is None:
            print("Terminating orchestrator process...")
            orchestrator.terminate()
            orchestrator.wait()

        # Stop and remove worker containers
        print("\nStopping and cleaning up worker containers...")
        for w in workers:
            try:
                print(f"Removing worker: {w.name}")
                w.remove(force=True)
            except Exception as e:
                print(f"Error removing container {w.name}: {e}")

    print("\n==================================================================")
    print("SecBench Combined-Target Experiment Completed successfully!")
    print("==================================================================")

if __name__ == "__main__":
    main()
