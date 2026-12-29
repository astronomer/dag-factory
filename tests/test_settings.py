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


def test_enable_default_dag_tag_defaults_to_true(monkeypatch):
    import importlib

    monkeypatch.delenv("AIRFLOW__DAG_FACTORY__ENABLE_DEFAULT_DAG_TAG", raising=False)
    try:
        importlib.reload(settings)
        assert settings.enable_default_dag_tag is True
    finally:
        importlib.reload(settings)


def test_enable_default_dag_tag_respects_env_var(monkeypatch):
    import importlib

    monkeypatch.setenv("AIRFLOW__DAG_FACTORY__ENABLE_DEFAULT_DAG_TAG", "false")
    try:
        importlib.reload(settings)
        assert settings.enable_default_dag_tag is False
    finally:
        monkeypatch.delenv("AIRFLOW__DAG_FACTORY__ENABLE_DEFAULT_DAG_TAG", raising=False)
        importlib.reload(settings)
