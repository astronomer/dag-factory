import pytest

from dagfactory import settings


@pytest.mark.parametrize(
    "value,expected_response",
    [
        ("f", False),
        ("false", False),
        ("0", False),
        ("", False),
        ("none", False),
        ("True", True),
        ("true", True),
        ("1", True),
    ],
)
def test_convert_to_boolean(value, expected_response):
    assert settings.convert_to_boolean(value) == expected_response


def test_enable_default_dag_tag_defaults_to_true():
    assert settings.enable_default_dag_tag is True


def test_enable_default_dag_tag_respects_env_var(monkeypatch):
    import importlib

    monkeypatch.setenv("AIRFLOW__DAG_FACTORY__ENABLE_DEFAULT_DAG_TAG", "false")
    try:
        importlib.reload(settings)
        assert settings.enable_default_dag_tag is False
    finally:
        monkeypatch.delenv("AIRFLOW__DAG_FACTORY__ENABLE_DEFAULT_DAG_TAG", raising=False)
        importlib.reload(settings)


def test_dagbuilder_respects_enable_default_dag_tag(monkeypatch):
    from dagfactory.dagbuilder import DagBuilder

    dag_config = {
        "default_args": {"owner": "airflow", "start_date": "2026-01-01"},
        "schedule": "@daily",
        "tags": ["tag1", "tag2"],
        "tasks": {"t1": {"operator": "airflow.providers.standard.operators.empty.EmptyOperator"}},
    }

    # Default (True): appends "dagfactory" without mutating caller's tags list
    dag_default = DagBuilder("tag_default_dag", dag_config, {}).build()["dag"]
    assert sorted(dag_default.tags) == ["dagfactory", "tag1", "tag2"]
    assert dag_config["tags"] == ["tag1", "tag2"]

    # Disabled (False): omits automatic "dagfactory" tag
    monkeypatch.setattr(settings, "enable_default_dag_tag", False)
    dag_no_default = DagBuilder("tag_disabled_dag", dag_config, {}).build()["dag"]
    assert sorted(dag_no_default.tags) == ["tag1", "tag2"]

    # Disabled (False) with explicit "dagfactory" in YAML: preserves user's explicit tag
    explicit_config = {**dag_config, "tags": ["tag1", "dagfactory"]}
    dag_explicit = DagBuilder("tag_explicit_dag", explicit_config, {}).build()["dag"]
    assert sorted(dag_explicit.tags) == ["dagfactory", "tag1"]

    # Disabled (False) with no tags configured: stays empty
    no_tags_config = {k: v for k, v in dag_config.items() if k != "tags"}
    dag_empty = DagBuilder("tag_empty_dag", no_tags_config, {}).build()["dag"]
    assert list(dag_empty.tags) == []
