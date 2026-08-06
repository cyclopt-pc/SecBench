"""Multiprocessing workload — tests recursive PID child-tree tracking."""
import multiprocessing
def worker(n):
    total = sum(i * i for i in range(n))
    print(f"WORKER:{total}")
if __name__ == "__main__":
    # Use 'spawn' to be robust across python versions/environments
    multiprocessing.set_start_method('spawn', force=True)
    processes = []
    for val in [5_000_000, 5_000_000]:
        p = multiprocessing.Process(target=worker, args=(val,))
        processes.append(p)
        p.start()
    for p in processes:
        p.join()
    print("DONE")
