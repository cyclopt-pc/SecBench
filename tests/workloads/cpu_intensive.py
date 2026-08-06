"""CPU-intensive workload with deterministic output and visible memory footprint."""
import sys
import time
result = 0
for i in range(20_000_000):
    result += i * i
# Allocate ~50MB to produce visible memory peak
data = bytearray(50 * 1024 * 1024)
# Sleep briefly so the monitor registers the memory allocation
time.sleep(0.5)
print(f"RESULT:{result}")
sys.exit(0)
