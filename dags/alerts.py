"""
Failure alert for the Airflow DAGs (on_failure_callback).

Airflow calls notify_failure once a task has failed for good, i.e. after its last
retry. The message is always written to the log. If ALERT_WEBHOOK_URL is set in .env,
it is also sent there as {"text": ...}, the format that Slack and Google Chat accept.
"""

import logging
import os

import requests

log = logging.getLogger(__name__)


def notify_failure(context: dict) -> None:
    ti = context["task_instance"]
    text = f"Pipeline failure: {ti.dag_id}.{ti.task_id}, run {ti.run_id}, attempt {ti.try_number}"
    log.error(text)

    url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return
    try:
        requests.post(url, json={"text": text}, timeout=10).raise_for_status()
    except requests.RequestException as exc:
        # Log only the error type: the webhook URL is a secret and is part of the message.
        log.error("Alert could not be sent (%s)", type(exc).__name__)
