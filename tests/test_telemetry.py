import logging
import socket
from unittest.mock import patch

import httpx
import pytest

from dagfactory import telemetry


def test_should_emit_is_true_by_default():
    assert telemetry.should_emit()


@patch("dagfactory.settings.enable_telemetry", True)
def test_should_emit_is_true_when_only_enable_telemetry_is_true():
    assert telemetry.should_emit()


@patch("dagfactory.settings.do_not_track", True)
def test_should_emit_is_false_when_do_not_track():
    assert not telemetry.should_emit()


@patch("dagfactory.settings.no_analytics", True)
def test_should_emit_is_false_when_no_analytics():
    assert not telemetry.should_emit()


def test_collect_standard_usage_metrics():
    metrics = telemetry.collect_standard_usage_metrics()
    expected_keus = [
        "airflow_version",
        "dagfactory_version",
        "platform_machine",
        "platform_system",
        "python_version",
        "variables",
    ]
    assert sorted(metrics.keys()) == expected_keus


class MockFailedResponse:
    is_success = False
    status_code = "404"
    text = "Non existent URL"


@patch("dagfactory.telemetry.httpx.get", return_value=MockFailedResponse())
def test_emit_usage_metrics_is_unsuccessful(mock_httpx_get, caplog):
    sample_metrics = {
        "dagfactory_version": "0.2.0a1",
        "airflow_version": "2.10.1",
        "python_version": "3.11",
        "platform_system": "darwin",
        "platform_machine": "amd64",
        "event_type": "dag_run",
        "status": "success",
        "dag_hash": "d151d1fa2f03270ea116cc7494f2c591",
        "task_count": 3,
    }
    is_success = telemetry.emit_usage_metrics(sample_metrics)
    mock_httpx_get.assert_called_once_with(
        f"""https://astronomer.gateway.scarf.sh/dag-factory/v2/0.2.0a1/2.10.1/3.11/darwin/amd64/dag_run/success/d151d1fa2f03270ea116cc7494f2c591/3""",
        timeout=1.0,
        follow_redirects=True,
    )
    assert not is_success
    log_msg = f"""Unable to emit usage metrics to https://astronomer.gateway.scarf.sh/dag-factory/v2/0.2.0a1/2.10.1/3.11/darwin/amd64/dag_run/success/d151d1fa2f03270ea116cc7494f2c591/3. Status code: 404. Message: Non existent URL"""
    assert caplog.text.startswith("WARNING")
    assert log_msg in caplog.text


@patch("dagfactory.telemetry.httpx.get", side_effect=httpx.ConnectError(message="Something is not right"))
def test_emit_usage_metrics_fails(mock_httpx_get, caplog):
    sample_metrics = {
        "dagfactory_version": "0.2.0a1",
        "airflow_version": "2.10.1",
        "python_version": "3.11",
        "platform_system": "darwin",
        "platform_machine": "amd64",
        "event_type": "dag_run",
        "status": "success",
        "dag_hash": "d151d1fa2f03270ea116cc7494f2c591",
        "task_count": 3,
    }
    is_success = telemetry.emit_usage_metrics(sample_metrics)
    mock_httpx_get.assert_called_once_with(
        f"""https://astronomer.gateway.scarf.sh/dag-factory/v2/0.2.0a1/2.10.1/3.11/darwin/amd64/dag_run/success/d151d1fa2f03270ea116cc7494f2c591/3""",
        timeout=1.0,
        follow_redirects=True,
    )
    assert not is_success
    log_msg = f"""Unable to emit usage metrics to https://astronomer.gateway.scarf.sh/dag-factory/v2/0.2.0a1/2.10.1/3.11/darwin/amd64/dag_run/success/d151d1fa2f03270ea116cc7494f2c591/3. An error occurred: Something is not right."""
    assert caplog.text.startswith("WARNING")
    assert log_msg in caplog.text


@patch("dagfactory.telemetry.httpx.get", side_effect=socket.gaierror(-3, "Temporary failure in name resolution"))
def test_emit_usage_metrics_fails_with_dns_error(mock_httpx_get, caplog):
    sample_metrics = {
        "dagfactory_version": "0.2.0a1",
        "airflow_version": "2.10.1",
        "python_version": "3.11",
        "platform_system": "darwin",
        "platform_machine": "amd64",
        "event_type": "dag_run",
        "status": "success",
        "dag_hash": "d151d1fa2f03270ea116cc7494f2c591",
        "task_count": 3,
    }
    is_success = telemetry.emit_usage_metrics(sample_metrics)
    mock_httpx_get.assert_called_once_with(
        f"""https://astronomer.gateway.scarf.sh/dag-factory/v2/0.2.0a1/2.10.1/3.11/darwin/amd64/dag_run/success/d151d1fa2f03270ea116cc7494f2c591/3""",
        timeout=1.0,
        follow_redirects=True,
    )
    assert not is_success
    log_msg = f"""Unable to emit usage metrics to https://astronomer.gateway.scarf.sh/dag-factory/v2/0.2.0a1/2.10.1/3.11/darwin/amd64/dag_run/success/d151d1fa2f03270ea116cc7494f2c591/3. An error occurred: [Errno -3] Temporary failure in name resolution."""
    assert caplog.text.startswith("WARNING")
    assert log_msg in caplog.text


@pytest.mark.integration
def test_emit_usage_metrics_succeeds(caplog):
    caplog.set_level(logging.DEBUG)
    sample_metrics = {
        "dagfactory_version": "0.2.0a1",
        "airflow_version": "2.10.1",
        "python_version": "3.11",
        "platform_system": "darwin",
        "platform_machine": "amd64",
        "event_type": "dag_run",
        "status": "success",
        "dag_hash": "d151d1fa2f03270ea116cc7494f2c591",
        "task_count": 3,
    }
    is_success = telemetry.emit_usage_metrics(sample_metrics)
    assert is_success
    assert caplog.text.startswith("DEBUG")
    assert "Telemetry is enabled. Emitting the following usage metrics to" in caplog.text


@patch("dagfactory.telemetry.should_emit", return_value=False)
def test_emit_usage_metrics_if_enabled_fails(mock_should_emit, caplog):
    caplog.set_level(logging.DEBUG)
    assert not telemetry.emit_usage_metrics_if_enabled("any", {})
    assert caplog.text.startswith("DEBUG")
    assert "Telemetry is disabled. To enable it, export AIRFLOW__DAG_FACTORY__ENABLE_TELEMETRY=True." in caplog.text


@patch("dagfactory.telemetry.should_emit", return_value=True)
@patch("dagfactory.telemetry.collect_standard_usage_metrics", return_value={"k1": "v1", "k2": "v2", "variables": {}})
@patch("dagfactory.telemetry.emit_usage_metrics")
def test_emit_usage_metrics_if_enabled_succeeds(
    mock_emit_usage_metrics, mock_collect_standard_usage_metrics, mock_should_emit
):
    assert telemetry.emit_usage_metrics_if_enabled("any", {"k2": "v2"})
    mock_emit_usage_metrics.assert_called_once()
    assert mock_emit_usage_metrics.call_args.args[0] == {
        "k1": "v1",
        "k2": "v2",
        "event_type": "any",
        "variables": {"k2": "v2"},
    }


def _round_trip_serialize_dag(dag):
    try:
        from airflow.serialization.serialized_objects import DagSerialization

        return DagSerialization.from_dict(DagSerialization.to_dict(dag))
    except (ImportError, AttributeError):
        from airflow.serialization.serialized_objects import SerializedDAG

        return SerializedDAG.from_dict(SerializedDAG.to_dict(dag))


@pytest.mark.parametrize(
    "hook_name,expected_status",
    [
        ("on_dag_run_success", "success"),
        ("on_dag_run_failed", "failed"),
    ],
)
@patch("dagfactory.listeners.runtime_event.telemetry.emit_usage_metrics_if_enabled")
def test_runtime_event_emits_telemetry_when_default_tag_disabled(
    mock_emit, monkeypatch, hook_name, expected_status
):
    from unittest.mock import MagicMock

    from dagfactory import settings
    from dagfactory.dagbuilder import DagBuilder
    from dagfactory.listeners import runtime_event
    from tests.utils import get_bash_operator_path

    monkeypatch.setattr(settings, "enable_default_dag_tag", False)
    dag = DagBuilder(
        "telemetry_no_tag_dag",
        {
            "default_args": {"owner": "airflow", "start_date": "2026-01-01"},
            "schedule": "@daily",
            "tags": ["custom"],
            "tasks": {"t1": {"operator": get_bash_operator_path(), "bash_command": "echo ok"}},
        },
        {},
    ).build()["dag"]
    assert "dagfactory" not in dag.tags

    # Verify both the in-memory DAG and a serialized DAG (as loaded by the Airflow scheduler)
    for candidate_dag in (dag, _round_trip_serialize_dag(dag)):
        assert runtime_event.is_dagfactory_dag(candidate_dag) is True
        dag_run = MagicMock()
        dag_run.dag_id = candidate_dag.dag_id
        dag_run.dag_hash = "abc123"
        dag_run.get_dag.return_value = candidate_dag

        mock_emit.reset_mock()
        getattr(runtime_event, hook_name)(dag_run, "done")
        mock_emit.assert_called_once()
        event_type, metrics = mock_emit.call_args.args
        assert event_type == runtime_event.DAG_RUN
        assert metrics["status"] == expected_status
        assert metrics["task_count"] == 1


def test_is_dagfactory_dag_distinguishes_plain_and_legacy_dags():
    from types import SimpleNamespace

    from dagfactory.listeners.runtime_event import is_dagfactory_dag

    assert is_dagfactory_dag(None) is False
    assert is_dagfactory_dag(SimpleNamespace(tags=["other"], default_args={})) is False
    assert is_dagfactory_dag(SimpleNamespace(tags=["dagfactory"], default_args={})) is True
    assert (
        is_dagfactory_dag(SimpleNamespace(tags=[], default_args={"is_dagfactory_auto_generated": True})) is True
    )
