"""Tests for the failure alert. No network: requests.post is replaced."""
from types import SimpleNamespace

import pytest
import requests

import alerts

CONTEXT = {"task_instance": SimpleNamespace(
    dag_id="cloud_daily", task_id="bq_stage", run_id="scheduled__x", try_number=3)}


@pytest.fixture
def sent(monkeypatch):
    calls = []

    def post(url, json, timeout):
        calls.append((url, json["text"]))
        return SimpleNamespace(raise_for_status=lambda: None)

    monkeypatch.setattr(alerts.requests, "post", post)
    return calls


def test_without_webhook_only_logs(monkeypatch, sent, caplog):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    alerts.notify_failure(CONTEXT)
    assert sent == []
    assert "cloud_daily.bq_stage" in caplog.text


def test_webhook_gets_dag_task_and_run(monkeypatch, sent):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://example.invalid/hook")
    alerts.notify_failure(CONTEXT)
    [(url, text)] = sent
    assert url == "https://example.invalid/hook"
    assert "cloud_daily.bq_stage" in text and "scheduled__x" in text


def test_failed_alert_does_not_raise_or_log_the_url(monkeypatch, caplog):
    def post(url, json, timeout):
        raise requests.ConnectionError(f"cannot reach {url}")

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://example.invalid/secret-token")
    monkeypatch.setattr(alerts.requests, "post", post)
    alerts.notify_failure(CONTEXT)
    assert "ConnectionError" in caplog.text
    assert "secret-token" not in caplog.text
