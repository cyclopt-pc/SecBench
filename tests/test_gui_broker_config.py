"""Regression tests for broker configuration and discovery in the dashboard."""

from email.message import Message
import importlib.util
import inspect
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import urllib.error
import urllib.request
import urllib.response
from unittest.mock import Mock

import dotenv
import pytest

from monitoring_gui import consumer, data_manager


@pytest.fixture(name="load_gui")
def gui_loader_fixture(monkeypatch, tmp_path):
    """Load the real Dash app with an isolated .env and no broker connections."""
    gui_dir = Path(consumer.__file__).resolve().parent
    read_dotenv = dotenv.dotenv_values
    open_file = open
    env_path = tmp_path / ".env"

    def configured_open(path, *args, **kwargs):
        if Path(path) == gui_dir / "config.json":
            return StringIO(json.dumps({"amqp_url": "amqp://json-override.example/"}))
        return open_file(path, *args, **kwargs)

    monkeypatch.setattr("builtins.open", configured_open)
    monkeypatch.setattr(dotenv, "dotenv_values", lambda _path: read_dotenv(env_path))
    monkeypatch.setattr(data_manager, "list_csv_files", lambda: [])
    monkeypatch.setattr(data_manager, "resolve_results_dir", lambda: [str(tmp_path)])
    monkeypatch.setenv("AMQP_URL", "amqp://environment-override.example/")

    def load(content):
        if content is not None:
            env_path.write_text(content, encoding="utf-8")
        spec = importlib.util.spec_from_file_location("monitoring_gui.app", gui_dir / "app.py")
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, "monitoring_gui.app", module)
        spec.loader.exec_module(module)
        return module

    return load


def _components(value):
    if isinstance(value, dict):
        if "props" in value:
            yield value
        for child in value.values():
            yield from _components(child)
    elif isinstance(value, list):
        for child in value:
            yield from _components(child)


def test_broker_comes_only_from_dotenv_and_credentials_stay_server_side(load_gui):
    url = "amqps://gui-credential-user:gui-secret-password@broker.example/%2F"
    module = load_gui(f"AMQP_URL={url}\n")
    assert module.AMQP_URL == url
    assert module.BROKER_HOST == "broker.example"
    assert module.BROKER_CONFIG_ERROR is None

    client = module.app.server.test_client()
    layout = client.get("/_dash-layout")
    assert layout.status_code == 200
    text = layout.get_data(as_text=True)
    assert "broker.example" in text
    assert "gui-credential-user" not in text
    assert "gui-secret-password" not in text
    assert "amqp-url-input" not in text

    dependencies = client.get("/_dash-dependencies")
    assert dependencies.status_code == 200
    assert "amqp-url-input" not in dependencies.get_data(as_text=True)
    for callback in module.app.callback_map.values():
        parameters = inspect.signature(callback["callback"].__wrapped__).parameters
        assert len(parameters) == len(callback["inputs"]) + len(callback["state"])


@pytest.mark.parametrize("content", [None, "", "AMQP_URL=\n", "AMQP_URL=file:///etc/passwd\n"])
def test_missing_or_invalid_dotenv_disables_only_broker_features(load_gui, monkeypatch, content):
    module = load_gui(content)
    assert module.BROKER_HOST is None
    assert module.BROKER_CONFIG_ERROR
    response = module.app.server.test_client().get("/_dash-layout")
    assert response.status_code == 200
    components = {
        component["props"].get("id"): component["props"]
        for component in _components(response.get_json())
        if isinstance(component["props"].get("id"), str)
    }
    assert components["btn-discover-queues"]["disabled"] is True
    assert components["btn-consumer-toggle"]["disabled"] is True
    assert "csv-picker" in components
    discovery = Mock()
    startup = Mock()
    monkeypatch.setattr(module, "fetch_rabbitmq_queues", discovery)
    monkeypatch.setattr(module, "consumer_manager", SimpleNamespace(
        is_running=lambda: False, start_all=startup
    ))
    monkeypatch.setattr(module, "ctx", SimpleNamespace(triggered_id="btn-consumer-toggle"))

    assert ".env" in module.discover_broker_queues(1, [])[2].children
    assert ".env" in module.handle_consumer_toggle(1, 0, [], [])[3].children
    discovery.assert_not_called()
    startup.assert_not_called()


def test_discovery_and_startup_use_the_same_configured_url(load_gui, monkeypatch):
    url = "amqps://user:password@broker.example/team"
    module = load_gui(f"AMQP_URL={url}\n")
    discovery = Mock(return_value=[{"name": "secbench-test", "messages": 4}])
    startup = Mock()
    monkeypatch.setattr(module, "fetch_rabbitmq_queues", discovery)
    monkeypatch.setattr(module, "consumer_manager", SimpleNamespace(
        is_running=lambda: False,
        start_all=startup,
        get_status=lambda: {
            "overall_status": "STOPPED", "total_messages": 0, "queue_details": [], "error": ""
        },
    ))
    monkeypatch.setattr(module, "ctx", SimpleNamespace(triggered_id="btn-consumer-toggle"))
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)

    options, values, _info = module.discover_broker_queues(1, [])
    assert values == ["secbench-test"]
    assert options[0]["value"] == "secbench-test"
    discovery.assert_called_once_with(url, candidate_queues=[])
    module.handle_consumer_toggle(1, 0, ["secbench-test"], [])
    assert startup.call_args.kwargs["amqp_url"] == url
    assert startup.call_args.kwargs["queues_input"] == ["secbench-test"]


@pytest.mark.parametrize("url", [
    "file:///etc/passwd", "ftp://localhost/", "http://localhost/", "amqp:///missing-host",
    "amqp://local\nhost/", "amqp://localhost\\@other.example/", "amqp://localhost:99999/",
    "amqp://localhost/#fragment", "amqp://user@other.example@localhost/",
])
def test_invalid_urls_never_reach_management_or_fallback(monkeypatch, url):
    opener = Mock()
    fallback = Mock()
    monkeypatch.setattr(urllib.request, "build_opener", opener)
    monkeypatch.setattr(consumer, "check_queue_exists_amqp", fallback)

    assert consumer.fetch_rabbitmq_queues(url, ["secbench-test"]) == []
    opener.assert_not_called()
    fallback.assert_not_called()


@pytest.mark.parametrize("host", ["localhost", "broker.example", "[::1]"])
@pytest.mark.parametrize("scheme", ["amqp", "amqps"])
def test_discovery_preserves_host_authentication_and_encoded_vhost(monkeypatch, host, scheme):
    requests = []

    def open_request(request, timeout):
        assert timeout == 3.0
        requests.append(request)
        response = BytesIO(b'[{"name": "secbench-test"}]')
        response.status = 200
        return response

    monkeypatch.setattr(
        urllib.request, "build_opener", lambda *args: SimpleNamespace(open=open_request)
    )

    result = consumer.fetch_rabbitmq_queues(f"{scheme}://user:password@{host}/team%2Fone")
    assert result[0]["name"] == "secbench-test"
    authority = host if scheme == "amqps" else f"{host}:15672"
    transport = "https" if scheme == "amqps" else "http"
    assert requests[0].full_url == f"{transport}://{authority}/api/queues/team%2Fone"
    assert requests[0].get_header("Authorization").startswith("Basic ")


@pytest.mark.parametrize("location", [
    "http://169.254.169.254/latest/meta-data/", "https://other.example/",
    "ftp://localhost/secrets", "file:///etc/passwd", "http://localhost/another-path",
])
def test_discovery_does_not_follow_redirects(monkeypatch, location):
    requests = []

    def redirect_response(_handler, request):
        requests.append(request.full_url)
        headers = Message()
        headers["Location"] = location
        response = urllib.response.addinfourl(
            BytesIO(b""), headers, request.full_url, code=302
        )
        response.msg = "Found"
        return response

    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setattr(urllib.request.HTTPHandler, "http_open", redirect_response)
    assert consumer.fetch_rabbitmq_queues("amqp://localhost/%2F") == []
    assert requests == [
        "http://localhost:15672/api/queues/%2F", "http://localhost:15672/api/queues",
        "http://localhost/api/queues/%2F", "http://localhost/api/queues",
    ]


def test_management_failure_keeps_amqp_fallback_on_the_same_broker(monkeypatch):
    url = "amqps://user:password@broker.example/%2F"
    result = [{"name": "secbench-test", "messages": 3}]
    fallback = Mock(return_value=result)
    opener = SimpleNamespace(open=Mock(side_effect=urllib.error.URLError("Unavailable")))
    monkeypatch.setattr(urllib.request, "build_opener", lambda *args: opener)
    monkeypatch.setattr(consumer, "check_queue_exists_amqp", fallback)

    assert consumer.fetch_rabbitmq_queues(url, ["secbench-test"]) == result
    fallback.assert_called_once_with(url, ["secbench-test"])
