import base64
import csv
import ipaddress
import json
import os
import re
import threading
import time
from typing import Dict, Any, List, Optional, Union
import urllib.parse
import urllib.request

import pika


def parse_broker_url(url):
    """Validate the configured AMQP URL before using its host for discovery."""
    if (
        not isinstance(url, str)
        or any(ord(char) <= 32 or ord(char) == 127 for char in url)
        or "\\" in url
    ):
        raise ValueError("Invalid AMQP_URL")
    try:
        parsed = urllib.parse.urlsplit(url)
        if (
            parsed.scheme not in ("amqp", "amqps")
            or not parsed.hostname
            or parsed.fragment
            or parsed.netloc.count("@") > 1
            or (parsed.port is not None and not 1 <= parsed.port <= 65535)
        ):
            raise ValueError("Invalid AMQP_URL")
        hostname = parsed.hostname.encode("idna").decode("ascii")
        if ":" in hostname:
            ipaddress.IPv6Address(hostname)
        elif len(hostname) > 253 or not all(
            re.fullmatch(r"[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?", label)
            for label in hostname.rstrip(".").split(".")
        ):
            raise ValueError("Invalid AMQP_URL")
    except (ValueError, UnicodeError):
        raise ValueError("Invalid AMQP_URL") from None
    return parsed


class _RejectRedirects(urllib.request.HTTPRedirectHandler):
    """Keep discovery on the configured broker and avoid forwarding its credentials."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_queue_exists_amqp(amqp_url: str, candidate_queues: List[str]) -> List[Dict[str, Any]]:
    """Passively checks via AMQP protocol which candidate queues actually exist
    on the online broker.
    """
    confirmed = []
    if not amqp_url or not candidate_queues:
        return confirmed

    try:
        params = pika.URLParameters(amqp_url)
        params.socket_timeout = 3.0
        conn = pika.BlockingConnection(params)
        channel = conn.channel()

        for q in candidate_queues:
            if not q or not isinstance(q, str):
                continue
            try:
                res = channel.queue_declare(queue=q, passive=True)
                confirmed.append({
                    "name": q,
                    "messages": res.method.message_count,
                    "consumers": res.method.consumer_count,
                    "state": "running"
                })
            except Exception:
                try:
                    if conn.is_open:
                        channel = conn.channel()
                except Exception:
                    break

        if conn.is_open:
            conn.close()
    except Exception:
        pass

    return confirmed


def fetch_rabbitmq_queues(
    amqp_url: str, candidate_queues: Optional[List[str]] = None
) -> List[Dict[str, Any]]:
    """
    Attempts to discover active queues from the online RabbitMQ broker.
    1. Queries HTTP/HTTPS Management REST API (CloudAMQP, local, and remote brokers).
    2. Performs AMQP passive queue declarations for candidate queues over AMQP connection.
    """
    if not amqp_url:
        return []

    try:
        parsed = parse_broker_url(amqp_url)
    except ValueError:
        return []

    # 1. Try HTTP / HTTPS Management API with Basic Auth
    try:
        username = urllib.parse.unquote(parsed.username) if parsed.username else "guest"
        password = urllib.parse.unquote(parsed.password) if parsed.password else "guest"
        hostname = parsed.hostname.encode("idna").decode("ascii")
        authority = f"[{hostname}]" if ":" in hostname else hostname
        vhost = urllib.parse.quote(urllib.parse.unquote(parsed.path.strip("/") or "/"), safe="")

        auth_str = f"{username}:{password}"
        b64_auth = base64.b64encode(auth_str.encode("utf-8")).decode("utf-8")

        is_ssl = parsed.scheme == "amqps"

        endpoints = []
        if is_ssl:
            endpoints.extend([
                f"https://{authority}/api/queues/{vhost}",
                f"https://{authority}/api/queues",
                f"https://{authority}:15672/api/queues/{vhost}",
                f"https://{authority}:15672/api/queues",
            ])
        else:
            endpoints.extend([
                f"http://{authority}:15672/api/queues/{vhost}",
                f"http://{authority}:15672/api/queues",
                f"http://{authority}/api/queues/{vhost}",
                f"http://{authority}/api/queues",
            ])

        opener = urllib.request.build_opener(_RejectRedirects())
        for mgmt_url in endpoints:
            try:
                destination = urllib.parse.urlsplit(mgmt_url)
                if (
                    destination.scheme not in ("http", "https")
                    or destination.hostname != hostname
                    or destination.port not in (None, 15672)
                ):
                    continue
                req = urllib.request.Request(mgmt_url)
                req.add_header("Authorization", f"Basic {b64_auth}")
                with opener.open(req, timeout=3.0) as resp:
                    if resp.status == 200:
                        data = json.loads(resp.read().decode("utf-8"))
                        if isinstance(data, list):
                            results = [
                                {
                                    "name": q.get("name"),
                                    "messages": q.get("messages", 0),
                                    "consumers": q.get("consumers", 0),
                                    "state": q.get("state", "running")
                                }
                                for q in data if isinstance(q, dict) and "name" in q
                            ]
                            if results:
                                return results
            except Exception:
                continue
    except Exception:
        pass

    # 2. Fallback to AMQP passive check on candidate queues
    if candidate_queues:
        confirmed = check_queue_exists_amqp(amqp_url, candidate_queues)
        if confirmed:
            return confirmed

    return []


class SingleConsumerThread:
    """Manages an individual AMQP consumer thread for a specific queue."""
    def __init__(self, amqp_url: str, queue_name: str, available_cpus: int, results_dir: str):
        self.amqp_url = amqp_url
        self.queue_name = queue_name
        self.available_cpus = available_cpus
        self.results_dir = results_dir

        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._status = "STOPPED"
        self._error_msg = ""
        self._msg_count = 0
        self._last_msg_time: Optional[float] = None
        self._connection: Optional[pika.BlockingConnection] = None
        self._lock = threading.Lock()

    def is_running(self) -> bool:
        with self._lock:
            return self._status in ("CONNECTING", "RUNNING")

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "queue_name": self.queue_name,
                "status": self._status,
                "message_count": self._msg_count,
                "last_msg_time": self._last_msg_time,
                "error": self._error_msg,
            }

    def start(self):
        with self._lock:
            self._stop_event.clear()
            self._status = "CONNECTING"
            self._error_msg = ""
            self._msg_count = 0
            self._last_msg_time = None

        self._thread = threading.Thread(
            target=self._run_consumer,
            name=f"ConsumerThread-{self.queue_name}",
            daemon=True
        )
        self._thread.start()

    def stop(self):
        self._stop_event.set()
        with self._lock:
            if self._connection and self._connection.is_open:
                try:
                    self._connection.add_callback_threadsafe(self._connection.close)
                except Exception:
                    pass
            self._status = "STOPPING"

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

        with self._lock:
            self._status = "STOPPED"

    def _run_consumer(self):
        csv_path = os.path.join(self.results_dir, f"{self.queue_name}.csv")
        os.makedirs(self.results_dir, exist_ok=True)

        def callback(ch, method, _properties, body):
            if self._stop_event.is_set():
                ch.stop_consuming()
                return

            try:
                received_metrics = json.loads(body.decode())
                num_rows = len(received_metrics.get("sample_milliseconds", []))
                rows = []

                def _flatten_at(prefix, value, i, out):
                    """Recursively extract sample i from any nested metric structure."""
                    if isinstance(value, list):
                        if i >= len(value):
                            return
                        item = value[i]
                        if isinstance(item, dict):
                            # e.g. memory_values[i] = {rss: ..., uss: ...}
                            for k, v in item.items():
                                out[f"{prefix}_{k}"] = v
                        else:
                            out[prefix] = item
                    elif isinstance(value, dict):
                        # e.g. container_cpu_stats = {cpu_percent: [...], ...}
                        # or   container_io_stats  = {read_bytes: {sda: [...]}}
                        # or   container_network_stats = {eth0: {rx_bytes: [...]}}
                        for k, v in value.items():
                            _flatten_at(f"{prefix}_{k}", v, i, out)
                    # scalars (metadata fields etc.) are skipped intentionally

                for i in range(num_rows):
                    row = {}
                    for key, values in received_metrics.items():
                        if key == "metadata":       # skip non-timeseries metadata
                            continue
                        _flatten_at(key, values, i, row)
                    rows.append(row)

                if rows:
                    existing_header = []
                    if os.path.exists(csv_path) and os.path.getsize(csv_path) > 0:
                        try:
                            with open(csv_path, 'r', newline='', encoding='utf-8') as f:
                                existing_header = next(csv.reader(f), [])
                        except Exception:
                            existing_header = []

                    incoming_keys = list(dict.fromkeys(k for r in rows for k in r.keys()))

                    if not existing_header:
                        final_header = incoming_keys
                        with open(csv_path, 'a', newline='', encoding='utf-8') as f:
                            writer = csv.writer(f)
                            writer.writerow(final_header)
                            for r in rows:
                                writer.writerow([r.get(col, '') for col in final_header])
                    else:
                        new_keys = [k for k in incoming_keys if k not in existing_header]
                        if new_keys:
                            final_header = existing_header + new_keys
                            with open(csv_path, 'r', newline='', encoding='utf-8') as f:
                                old_rows = list(csv.reader(f))[1:]
                            with open(csv_path, 'w', newline='', encoding='utf-8') as f:
                                writer = csv.writer(f)
                                writer.writerow(final_header)
                                for r in old_rows:
                                    writer.writerow(r + [''] * (len(final_header) - len(r)))
                                for r in rows:
                                    writer.writerow([r.get(col, '') for col in final_header])
                        else:
                            with open(csv_path, 'a', newline='', encoding='utf-8') as f:
                                writer = csv.writer(f)
                                for r in rows:
                                    writer.writerow([r.get(col, '') for col in existing_header])

                with self._lock:
                    self._msg_count += 1
                    self._last_msg_time = time.time()

                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                with self._lock:
                    self._error_msg = f"Processing error: {e}"

        try:
            params = pika.URLParameters(self.amqp_url)
            connection = pika.BlockingConnection(params)
            with self._lock:
                self._connection = connection
                self._status = "RUNNING"

            channel = connection.channel()
            # Experiment queues belong to SecBench. A passive declaration lets
            # the GUI consume an existing stream without accidentally creating
            # a queue with different expiration settings.
            channel.queue_declare(queue=self.queue_name, passive=True)
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=callback,
                auto_ack=False
            )

            while not self._stop_event.is_set() and connection.is_open:
                connection.process_data_events(time_limit=1)

        except Exception as e:
            with self._lock:
                self._error_msg = str(e)
                self._status = "ERROR"
        finally:
            with self._lock:
                if self._connection and self._connection.is_open:
                    try:
                        self._connection.close()
                    except Exception:
                        pass
                self._connection = None
                if self._status != "ERROR":
                    self._status = "STOPPED"


class MultiQueueConsumerManager:
    """Manages multiple queue consumer threads simultaneously."""
    def __init__(self):
        self._consumers: Dict[str, SingleConsumerThread] = {}
        self._lock = threading.Lock()

    def parse_queues(
        self, queues_input: Union[str, List[str], Dict[str, int]], default_cpus: int = 1
    ) -> Dict[str, int]:
        """
        Parses queue input (string, list, or dict of {queue_name: cpus}) into a
        dictionary of {queue_name: cpus}.
        """
        result = {}
        if not queues_input:
            return result

        if isinstance(queues_input, dict):
            for q, c in queues_input.items():
                try:
                    result[str(q).strip()] = int(c)
                except (ValueError, TypeError):
                    result[str(q).strip()] = default_cpus
            return result

        if isinstance(queues_input, list):
            items = queues_input
        else:
            items = [p.strip() for p in str(queues_input).split(",") if p.strip()]

        for item in items:
            if isinstance(item, str) and item.strip():
                clean_item = item.strip()
                if ":" in clean_item:
                    q, c = clean_item.split(":", 1)
                    try:
                        result[q.strip()] = int(c.strip())
                    except ValueError:
                        result[q.strip()] = default_cpus
                else:
                    result[clean_item] = default_cpus
        return result

    def is_running(self) -> bool:
        with self._lock:
            return any(c.is_running() for c in self._consumers.values())

    def start_all(
        self, amqp_url: str, queues_input: Union[str, List[str]],
        default_cpus: int = 1, results_dir: str = "results"
    ):
        self.stop_all()

        queue_map = self.parse_queues(queues_input, default_cpus)
        if not queue_map:
            return

        with self._lock:
            for q_name, cpus in queue_map.items():
                consumer = SingleConsumerThread(
                    amqp_url=amqp_url,
                    queue_name=q_name,
                    available_cpus=cpus,
                    results_dir=results_dir
                )
                self._consumers[q_name] = consumer
                consumer.start()

    def stop_all(self):
        with self._lock:
            consumers = list(self._consumers.values())
            self._consumers.clear()

        for c in consumers:
            c.stop()

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            statuses = [c.get_status() for c in self._consumers.values()]

        if not statuses:
            return {
                "overall_status": "STOPPED",
                "total_messages": 0,
                "active_queues_count": 0,
                "queue_details": [],
                "error": ""
            }

        total_msgs = sum(s["message_count"] for s in statuses)
        running_count = sum(1 for s in statuses if s["status"] == "RUNNING")
        error_queues = [s for s in statuses if s["status"] == "ERROR"]

        if running_count > 0:
            overall = "RUNNING"
        elif any(s["status"] == "CONNECTING" for s in statuses):
            overall = "CONNECTING"
        elif error_queues:
            overall = "ERROR"
        else:
            overall = "STOPPED"

        error_msg = (
            "; ".join(f"[{s['queue_name']}: {s['error']}]" for s in error_queues)
            if error_queues else ""
        )

        return {
            "overall_status": overall,
            "total_messages": total_msgs,
            "active_queues_count": running_count,
            "queue_details": statuses,
            "error": error_msg
        }


# Global multi-queue consumer manager instance
consumer_manager = MultiQueueConsumerManager()
