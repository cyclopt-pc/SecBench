"""
report.py — Summarise experiment results.
"""
import time


def print_summary(accuracy: float, elapsed: float, total_start: float) -> None:
    """Print a formatted summary of the training results."""
    total = time.time() - total_start
    print()
    print("=" * 60)
    print("  Benchmark Summary")
    print("=" * 60)
    print(f"  Random Forest   acc={accuracy:.4f}   train_time={elapsed:.1f}s")
    print("-" * 60)
    print(f"  Total wall time: {total:.1f}s")
    print("=" * 60)
