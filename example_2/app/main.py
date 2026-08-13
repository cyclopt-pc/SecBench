import time
import sys

print("=" * 60)
print("  SecBench Combined-Target Orchestrator App (Lightweight Coordinator)")
print("=" * 60)

start_time = time.time()
target_duration = 180  # 3 minutes

try:
    while True:
        elapsed = time.time() - start_time
        if elapsed >= target_duration:
            break

        # Display progress while doing absolutely no CPU/memory work
        sys.stdout.write(f"\r[{elapsed:.1f}s / {target_duration}s] Coordinator running...")
        sys.stdout.flush()
        time.sleep(1.0)

except KeyboardInterrupt:
    print("\nOrchestrator interrupted by signal.")

print("\n" + "=" * 60)
print("Orchestrator finished successfully.")
print("=" * 60)

