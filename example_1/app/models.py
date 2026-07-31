"""
models.py — Model training and evaluation.
"""
import time
import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline


def train_random_forest(X_train: np.ndarray, y_train: np.ndarray) -> tuple:
    """Train a Random Forest using all available CPU cores (CPU + RAM spike)."""
    print("[models] Training Random Forest (200 trees, n_jobs=-1)...")
    t0 = time.time()
    pipe = Pipeline([
        ('scaler', StandardScaler()),
        ('clf', RandomForestClassifier(
            n_estimators=200,
            max_depth=20,
            n_jobs=-1,
            random_state=42,
        )),
    ])
    pipe.fit(X_train, y_train)
    elapsed = time.time() - t0
    print(f"[models] Training done in {elapsed:.1f}s")
    return pipe, elapsed


def evaluate(pipe, X_test: np.ndarray, y_test: np.ndarray) -> float:
    """Score the pipeline on the test set."""
    subset_size = min(50_000, len(X_test))
    acc = pipe.score(X_test[:subset_size], y_test[:subset_size])
    print(f"[models] Accuracy: {acc:.4f}")
    return acc
