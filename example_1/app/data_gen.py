"""
data_gen.py — Dataset generation and feature engineering.
"""
import time
import numpy as np
from sklearn.datasets import make_classification
from sklearn.model_selection import train_test_split


def generate_dataset(n_samples: int = 500_000, n_features: int = 40, n_classes: int = 5):
    """Generate a large synthetic classification dataset."""
    print(f"[data_gen] Generating {n_samples:,} samples × {n_features} features...")
    t0 = time.time()
    X, y = make_classification(
        n_samples=n_samples,
        n_features=n_features,
        n_informative=20,
        n_redundant=10,
        n_classes=n_classes,
        random_state=42,
    )
    print(f"[data_gen] Raw dataset: {X.shape}  ({X.nbytes / 1e6:.0f} MB)  [{time.time()-t0:.1f}s]")
    return X, y


def engineer_features(X: np.ndarray) -> np.ndarray:
    """Add polynomial interaction features to the first 10 columns (RAM-heavy)."""
    print("[data_gen] Engineering polynomial features...")
    t0 = time.time()
    block = X[:, :10]
    poly = np.hstack([
        block ** 2,
        block ** 3,
        np.prod(block[:, :5], axis=1, keepdims=True),
        np.prod(block[:, 5:], axis=1, keepdims=True),
    ])
    X_rich = np.hstack([X, poly])
    print(f"[data_gen] Enriched shape: {X_rich.shape}  ({X_rich.nbytes / 1e6:.0f} MB)  [{time.time()-t0:.1f}s]")
    return X_rich


def prepare_splits(X: np.ndarray, y: np.ndarray, test_size: float = 0.2):
    """Train/test split."""
    return train_test_split(X, y, test_size=test_size, random_state=42)
