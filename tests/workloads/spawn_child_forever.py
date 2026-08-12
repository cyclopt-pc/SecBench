"""Keep a parent, child, and grandchild alive for process-tree timeout tests."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import time


child_program = """
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

signal.signal(signal.SIGTERM, signal.SIG_IGN)
grandchild_program = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(300)"
grandchild = subprocess.Popen([sys.executable, "-c", grandchild_program])
Path(os.environ["SECBENCH_TEST_PID_FILE"]).write_text(
    f"{os.getppid()},{os.getpid()},{grandchild.pid}",
    encoding="utf-8",
)
time.sleep(300)
"""

signal.signal(signal.SIGTERM, signal.SIG_IGN)
subprocess.Popen([sys.executable, "-c", child_program], env=os.environ.copy())

# Do not begin the long wait until the child has recorded the complete tree.
pid_file = Path(os.environ["SECBENCH_TEST_PID_FILE"])
deadline = time.time() + 5
while not pid_file.exists() and time.time() < deadline:
    time.sleep(0.01)
time.sleep(300)
