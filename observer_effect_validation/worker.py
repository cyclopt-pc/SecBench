import time
import os
import sys
import math

def do_cpu_work():
    # perform some trigonometric operations to consume CPU
    val = 0.0
    for i in range(10000):
        val += math.sin(i) * math.cos(i)
    return val

def do_mem_work():
    # temporarily allocate ~5MB memory
    data = [b"x" * 1024 * 1024 for _ in range(5)]
    time.sleep(0.01)
    del data

def do_io_work():
    # write and read a temporary file to consume Disk I/O
    filename = f"temp_io_{os.getpid()}_{time.time_ns()}.bin"
    try:
        with open(filename, "wb") as f:
            f.write(b"y" * 1024 * 512)  # 512 KB
        with open(filename, "rb") as f:
            _ = f.read()
    finally:
        if os.path.exists(filename):
            os.remove(filename)

def run_worker(duration=30):
    start_time = time.time()
    while time.time() - start_time < duration:
        do_cpu_work()
        do_mem_work()
        do_io_work()
        time.sleep(0.05)

if __name__ == "__main__":
    dur = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    run_worker(dur)
