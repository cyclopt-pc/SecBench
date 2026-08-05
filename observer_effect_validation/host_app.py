import sys
import os
import multiprocessing
import time

# Ensure worker import path works
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from worker import run_worker

def worker_proc(duration):
    run_worker(duration)

if __name__ == "__main__":
    duration = int(sys.argv[1]) if len(sys.argv) > 1 else 25
    print(f"Host App Main PID: {os.getpid()}")
    
    processes = []
    # Spawn 10 children
    for i in range(10):
        p = multiprocessing.Process(target=worker_proc, args=(duration,))
        p.start()
        processes.append(p)
        print(f"Spawned child {i+1} PID: {p.pid}")
        
    # Main process also performs work
    run_worker(duration)
    
    # Wait for all children to complete
    for p in processes:
        p.join()
    print("Host App finished.")
