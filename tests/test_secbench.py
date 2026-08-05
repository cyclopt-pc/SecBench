import pytest
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from secbench.secbench import SecBench

def test_secbench_initialization():
    bm = SecBench(interval=0.5)
    assert bm is not None
    assert bm.interval == 0.5
