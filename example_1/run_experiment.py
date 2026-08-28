"""Run the local ``sample.bin`` workload through SecBench under gVisor."""

from pathlib import Path
import sys
import time


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
EXPERIMENT_DIRECTORY = Path(__file__).resolve().parent
BINARY_NAME = "c972bbb9eada1f861e8eb91b08f067f90d832461997f3a34d88f6d7d92739c45.elf"

if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from secbench import SecBench  # noqa: E402


def main():
    binary_path = EXPERIMENT_DIRECTORY / BINARY_NAME
    if not binary_path.is_file():
        raise FileNotFoundError(
            f"Place the binary at {binary_path} before running this experiment."
        )

    analysis_id = f"exp-1"
    benchmark = SecBench(
        interval=0.1,
        cwd=str(EXPERIMENT_DIRECTORY),
        root_folder_path=str(REPOSITORY_ROOT),
        execution_environment="docker-gvisor",
        process_timeout=300,
        process_warning_timeout=100,
        cpu_limit=4,
        mem_limit="8g",
        save_to_file=True,
        streaming_mode=True,
    )

    success, dockerfile, results_directory, logs, _ = \
        benchmark.benchmark_command(
            command=f"./{BINARY_NAME}",
            analysis_id=analysis_id,
            setup_script="setup.sh",
        )

    print(f"Execution success: {success}")
    print(f"Analysis ID: {analysis_id}")
    print(f"Generated Dockerfile: {dockerfile}")
    print(f"Results directory: {results_directory}")
    print("Container output:")
    print(logs.decode(errors="replace") if isinstance(logs, bytes) else logs)


if __name__ == "__main__":
    main()

