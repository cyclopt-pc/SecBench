# Tests intentionally use internal AMQP helpers to verify broker connections and queue expiration.
# pylint: disable=protected-access

import csv
import json
import subprocess
import sys
import time
import uuid

import pika
import pytest

from conftest import is_docker_available
from monitoring_gui.consumer import SingleConsumerThread, MultiQueueConsumerManager
from secbench.secbench import SecBench

@pytest.mark.skipif(not is_docker_available(), reason="Docker is not available")
class TestAMQPIntegration:
    @pytest.fixture(autouse=True)
    def setup_rabbitmq_container(self):
        self.container_name = (  # pylint: disable=attribute-defined-outside-init
            f"test-rabbitmq-{uuid.uuid4().hex}"
        )
        print(f"\nStarting RabbitMQ container: {self.container_name}")
        try:
            result = subprocess.run([
                "docker", "run", "-d", "--name", self.container_name,
                "-p", "5672:5672", "rabbitmq:3"
            ], capture_output=True, text=True, check=False, timeout=120)
            if result.returncode:
                pytest.fail(f"RabbitMQ container startup failed:\n{result.stderr}\n{result.stdout}")

            last_error = "Connection did not become open"
            for _ in range(30):
                try:
                    params = pika.ConnectionParameters(
                        host="localhost", port=5672, socket_timeout=1.0,
                        stack_timeout=2.0, connection_attempts=1,
                    )
                    connection = pika.BlockingConnection(params)
                    if connection.is_open:
                        connection.close()
                        break
                except pika.exceptions.AMQPError as error:
                    last_error = f"{type(error).__name__}: {error}"
                time.sleep(1.0)
            else:
                try:
                    logs = subprocess.run(
                        ["docker", "logs", "--tail", "100", self.container_name],
                        capture_output=True, text=True, check=False, timeout=10,
                    )
                    diagnostics = f"{logs.stdout}\n{logs.stderr}"
                except (OSError, subprocess.TimeoutExpired) as error:
                    diagnostics = f"Could not retrieve container logs: {error}"
                pytest.fail(
                    f"RabbitMQ did not become ready. Last connection error: {last_error}\n"
                    f"Container logs:\n{diagnostics}"
                )

            yield
        finally:
            print(f"Stopping RabbitMQ container: {self.container_name}")
            cleanup = subprocess.run(
                ["docker", "rm", "-f", self.container_name],
                capture_output=True, text=True, check=False, timeout=30,
            )
            # A failed startup may never have created a container to remove.
            if cleanup.returncode and "No such container" not in cleanup.stderr:
                pytest.fail(
                    "RabbitMQ container cleanup failed:\n"
                    f"{cleanup.stderr}\n{cleanup.stdout}"
                )

    @staticmethod
    def _declare_queue(queue_name):
        params = pika.ConnectionParameters(host="localhost", port=5672)
        connection = pika.BlockingConnection(params)
        channel = connection.channel()
        channel.queue_declare(queue=queue_name, durable=True)
        connection.close()

    def test_publisher_sends_metrics(self, secbench_env, workloads_dir, monkeypatch):
        tmp_path = secbench_env["tmp_path"]

        # Configure environment variables for SecBench to stream to the local RabbitMQ
        monkeypatch.setenv("AMQP_URL", "amqp://guest:guest@localhost:5672/%2F")
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", "50")
        monkeypatch.setenv("UPDATE_INTERVAL", "1")
        analysis_id = "publisher-test"
        queue_name = f"secbench-{analysis_id}"

        bm = SecBench(
            interval=0.1,
            streaming_mode=True,
            save_to_file=False,
            cwd=str(tmp_path)
        )
        script_path = workloads_dir / "cpu_intensive.py"

        # Run target command to publish some metrics
        bm.benchmark_command(
            f"{sys.executable} {script_path}",
            analysis_id=analysis_id,
        )

        # Check publisher queue contents
        params = pika.ConnectionParameters(host='localhost', port=5672)
        conn = pika.BlockingConnection(params)
        channel = conn.channel()

        # Retrieve messages
        messages = []
        for _ in range(10):
            method_frame, _header_frame, body = channel.basic_get(
                queue=queue_name,
                auto_ack=True,
            )
            if method_frame:
                messages.append(json.loads(body.decode('utf-8')))
            else:
                time.sleep(0.3)

        conn.close()

        assert len(messages) > 0
        first_msg = messages[0]
        assert "sample_milliseconds" in first_msg
        assert "sys_cpu_times" in first_msg

    def test_publisher_to_consumer_roundtrip(self, secbench_env, workloads_dir, monkeypatch):
        tmp_path = secbench_env["tmp_path"]
        results_dir = secbench_env["results_dir"]

        analysis_id = "roundtrip-test"
        queue_name = f"secbench-{analysis_id}"
        amqp_url = "amqp://guest:guest@localhost:5672/%2F"

        # 1. Publish metrics so SecBench creates the experiment-owned queue.
        monkeypatch.setenv("AMQP_URL", amqp_url)
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", "50")
        monkeypatch.setenv("UPDATE_INTERVAL", "1")

        bm = SecBench(
            interval=0.1,
            streaming_mode=True,
            save_to_file=False,
            cwd=str(tmp_path)
        )
        script_path = workloads_dir / "cpu_intensive.py"
        bm.benchmark_command(
            f"{sys.executable} {script_path}",
            analysis_id=analysis_id,
        )

        # 2. Start the passive receiver after the queue exists.
        consumer = SingleConsumerThread(
            amqp_url=amqp_url,
            queue_name=queue_name,
            available_cpus=1,
            results_dir=str(results_dir)
        )
        consumer.start()

        # 3. Wait for the consumer to process the queued messages.
        time.sleep(1.0)
        assert consumer.is_running()
        time.sleep(2.0)

        # 4. Stop the consumer
        consumer.stop()
        assert not consumer.is_running()

        # 5. Verify that consumer created CSV and parsed it correctly
        csv_file = results_dir / f"{queue_name}.csv"
        assert csv_file.exists()

        with open(csv_file, "r") as f:
            reader = csv.reader(f)
            headers = next(reader)
            assert "sample_milliseconds" in headers
            assert "cpu_percentages" in headers

            data_row = next(reader)
            assert len(data_row) > 0

        # Check status info
        status = consumer.get_status()
        assert status["message_count"] > 0
        assert status["status"] == "STOPPED"

    def test_consumer_handles_empty_queue(self):
        queue_name = "test_empty_queue"
        amqp_url = "amqp://guest:guest@localhost:5672/%2F"
        self._declare_queue(queue_name)

        consumer = SingleConsumerThread(
            amqp_url=amqp_url,
            queue_name=queue_name,
            available_cpus=1,
            results_dir="/tmp"
        )
        consumer.start()
        time.sleep(1.0)

        assert consumer.is_running()
        status = consumer.get_status()
        assert status["status"] == "RUNNING"
        assert status["message_count"] == 0

        consumer.stop()
        assert not consumer.is_running()
        assert consumer.get_status()["status"] == "STOPPED"

    def test_multi_queue_consumer(self, secbench_env):
        results_dir = secbench_env["results_dir"]
        amqp_url = "amqp://guest:guest@localhost:5672/%2F"
        self._declare_queue("q1")
        self._declare_queue("q2")

        manager = MultiQueueConsumerManager()
        manager.start_all(
            amqp_url=amqp_url,
            queues_input="q1:2,q2:1",
            results_dir=str(results_dir)
        )
        time.sleep(1.5)

        assert manager.is_running()
        status = manager.get_status()
        assert status["overall_status"] == "RUNNING"
        assert status["active_queues_count"] == 2

        # Verify both queues detail list
        details = status["queue_details"]
        names = [d["queue_name"] for d in details]
        assert "q1" in names
        assert "q2" in names

        manager.stop_all()
        assert not manager.is_running()
        assert manager.get_status()["overall_status"] == "STOPPED"

    def test_experiment_queue_expires_with_its_messages(
        self, secbench_env, monkeypatch
    ):
        monkeypatch.setenv(
            "AMQP_URL", "amqp://guest:guest@localhost:5672/%2F"
        )
        monkeypatch.setenv("QUEUE_EXPIRATION_MINUTES", "0.01")
        benchmark = SecBench(
            streaming_mode=True,
            save_to_file=False,
            cwd=str(secbench_env["tmp_path"]),
        )
        benchmark._configure_analysis("expiry-test")
        queue_name = "secbench-expiry-test"

        connection, channel = benchmark._connect_to_AMQP()
        assert connection is not None
        channel.basic_publish(exchange="", routing_key=queue_name, body=b"pending")
        connection.close()

        # Declaring or checking the queue renews its expiration lease, including
        # passive declarations. Leave it completely untouched before probing.
        time.sleep(5)
        probe = pika.BlockingConnection(
            pika.ConnectionParameters(host="localhost", port=5672)
        )
        probe_channel = probe.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker):
            probe_channel.queue_declare(queue=queue_name, passive=True)
        if probe.is_open:
            probe.close()
