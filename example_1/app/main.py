"""
main.py — Entry point for the ML pipeline benchmark.

Orchestrates:
  data_gen  →  models  →  report
"""
import time

from data_gen import generate_dataset, engineer_features, prepare_splits
from models import train_random_forest, evaluate
from report import print_summary

print("=" * 60)
print("  ML Training Pipeline Benchmark")
print("=" * 60)

total_start = time.time()

X, y = generate_dataset(n_samples=500_000, n_features=40, n_classes=5)
X_rich = engineer_features(X)
X_train, X_test, y_train, y_test = prepare_splits(X_rich, y)

pipe, elapsed = train_random_forest(X_train, y_train)
acc = evaluate(pipe, X_test, y_test)

print_summary(accuracy=acc, elapsed=elapsed, total_start=total_start)
