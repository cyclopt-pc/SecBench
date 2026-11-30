"""Required integration infrastructure must fail visibly rather than skip tests."""
# pylint: disable=protected-access

from types import SimpleNamespace
from unittest.mock import Mock

import pika
import pytest

import conftest
import test_amqp_integration as amqp_tests


def rabbitmq_fixture(monkeypatch, *, startup_error="", cleanup_error=""):
    commands = []

    def run(command, **_kwargs):
        commands.append(command)
        error = (
            startup_error
            if command[1] == "run"
            else cleanup_error
            if command[1] == "rm"
            else ""
        )
        return SimpleNamespace(
            returncode=int(bool(error)),
            stderr=error,
            stdout="RabbitMQ startup diagnostics" if command[1] == "logs" else "",
        )

    monkeypatch.setattr(amqp_tests.subprocess, "run", run)
    monkeypatch.setattr(amqp_tests.time, "sleep", lambda _seconds: None)
    instance = amqp_tests.TestAMQPIntegration()
    fixture = amqp_tests.TestAMQPIntegration.setup_rabbitmq_container.__wrapped__(
        instance
    )
    return fixture, commands


def test_broker_readiness_failure_fails_with_logs_and_cleans_up(monkeypatch):
    fixture, commands = rabbitmq_fixture(monkeypatch)
    monkeypatch.setattr(
        pika,
        "BlockingConnection",
        Mock(side_effect=pika.exceptions.AMQPConnectionError("unreachable")),
    )
    with pytest.raises(pytest.fail.Exception, match="did not become ready") as failure:
        next(fixture)
    assert "AMQPConnectionError" in str(failure.value)
    assert "RabbitMQ startup diagnostics" in str(failure.value)
    assert commands[-1][1:3] == ["rm", "-f"]


def test_broker_startup_failure_is_not_a_skip(monkeypatch):
    fixture, commands = rabbitmq_fixture(
        monkeypatch, startup_error="port is already allocated"
    )
    with pytest.raises(pytest.fail.Exception, match="port is already allocated"):
        next(fixture)
    assert commands[-1][1:3] == ["rm", "-f"]


def test_broker_cleanup_failure_fails_teardown(monkeypatch):
    fixture, _commands = rabbitmq_fixture(
        monkeypatch, cleanup_error="daemon refused removal"
    )
    monkeypatch.setattr(
        pika,
        "BlockingConnection",
        Mock(return_value=SimpleNamespace(is_open=True, close=Mock())),
    )
    next(fixture)
    with pytest.raises(pytest.fail.Exception, match="daemon refused removal"):
        next(fixture)


def test_ci_requires_a_working_docker_daemon(monkeypatch):
    monkeypatch.setenv("SECBENCH_REQUIRE_DOCKER", "1")
    monkeypatch.setattr(
        conftest.subprocess,
        "run",
        lambda *_args, **_kwargs: SimpleNamespace(
            returncode=1, stderr="permission denied", stdout=""
        ),
    )
    with pytest.raises(pytest.UsageError, match="permission denied"):
        conftest.is_docker_available()


def test_missing_optional_local_docker_can_still_skip(monkeypatch):
    monkeypatch.delenv("SECBENCH_REQUIRE_DOCKER", raising=False)
    monkeypatch.setattr(
        conftest.subprocess,
        "run",
        Mock(side_effect=FileNotFoundError("docker missing")),
    )
    assert conftest.is_docker_available() is False
