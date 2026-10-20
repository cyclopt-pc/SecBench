import sys
import os
import socket

# Ensure package path is available
package_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if package_dir not in sys.path:
    sys.path.insert(0, package_dir)

# Direct script execution requires the package path setup above before this import.
from monitoring_gui.app import app  # pylint: disable=wrong-import-position


def find_free_port(start_port: int = 8050, max_attempts: int = 10) -> int:
    for candidate_port in range(start_port, start_port + max_attempts):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            res = sock.connect_ex(('127.0.0.1', candidate_port))
            if res != 0:  # Port is free
                return candidate_port
    return start_port


if __name__ == "__main__":
    port = int(os.environ.get("PORT", find_free_port(8050)))
    print("=" * 60)
    print("Starting Machine Real-Time Telemetry & Monitoring GUI...")
    print(f"Access the interface in your browser at: http://127.0.0.1:{port}")
    print("=" * 60)
    app.run(host="127.0.0.1", port=port, debug=False)
