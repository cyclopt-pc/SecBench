import os
import sys
import time
import psutil
import subprocess

current_dir = os.path.dirname(os.path.abspath(__file__))

def kill_orphans():
    print("[Orphans] Checking for running run_prometheus_clean.py background tasks...")
    current_pid = os.getpid()
    count = 0
    for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
        try:
            cmdline = proc.info['cmdline']
            if cmdline and any('run_prometheus_clean.py' in arg for arg in cmdline):
                if proc.info['pid'] != current_pid:
                    print(f"[Orphans] Killing process {proc.info['pid']}: {' '.join(cmdline)}")
                    proc.kill()
                    count += 1
        except Exception:
            pass
    if count > 0:
        print(f"[Orphans] Killed {count} processes.")
        time.sleep(2)
    else:
        print("[Orphans] No active background tasks found.")

def main():
    # Loop over runs 2 to 6
    for r in range(2, 7):
        # 1. Kill any orphans before we start to be absolutely sure the environment is clean
        kill_orphans()
        
        # 2. Run the single run
        cmd = [sys.executable, "run_prometheus_clean.py", "--single", str(r)]
        print(f"\n[Orchestrator] Starting subprocess: {' '.join(cmd)}")
        subprocess.run(cmd, cwd=current_dir, check=True)
        
        # 3. Kill orphans immediately after the subprocess exits
        kill_orphans()
        time.sleep(2)

if __name__ == "__main__":
    main()
