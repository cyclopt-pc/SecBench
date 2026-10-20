"""Tests for independent process-target filtering."""

# Tests intentionally call the internal PID filter to verify parent-child
# deduplication and process races.
# pylint: disable=protected-access

from secbench.secbench import SecBench


def test_child_pid_is_removed_when_selected_parent_is_present(monkeypatch):
    class FakeProcess:
        def __init__(self, pid):
            self.pid = pid

        def parents(self):
            ancestors = {10: [], 11: [10], 20: [], 21: [20]}
            return [FakeProcess(pid) for pid in ancestors[self.pid]]

    monkeypatch.setattr("secbench.secbench.psutil.Process", FakeProcess)

    assert SecBench._independent_root_pids([10, 11, 20, 21, 20]) == [10, 20]


def test_independent_processes_remain_separate_roots(monkeypatch):
    class FakeProcess:
        def __init__(self, pid):
            self.pid = pid

        def parents(self):
            return []

    monkeypatch.setattr("secbench.secbench.psutil.Process", FakeProcess)

    assert SecBench._independent_root_pids([10, 20]) == [10, 20]
