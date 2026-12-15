"""Logging terpusat dan notifikasi kegagalan (log file + webhook opsional)."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

import requests

from .config import Settings

log = logging.getLogger(__name__)


def setup_logging(settings: Settings | None = None, level: int = logging.INFO) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if settings is not None:
        settings.logs_dir.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(settings.logs_dir / "pipeline.log", encoding="utf-8"))
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )


def notify_failure(settings: Settings, context: str, error: BaseException) -> dict:
    """Catat alert ke alerts.jsonl dan kirim ke webhook bila FLIGHT_ALERT_WEBHOOK_URL diisi."""
    event = {
        "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "context": context,
        "error_type": type(error).__name__,
        "message": str(error),
    }
    log.error("ALERT %s", json.dumps(event, ensure_ascii=False))
    settings.logs_dir.mkdir(parents=True, exist_ok=True)
    with open(settings.logs_dir / "alerts.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(event, ensure_ascii=False) + "\n")
    if settings.alert_webhook_url:
        try:
            requests.post(
                settings.alert_webhook_url,
                json={"text": f"[flight-pipeline] {context}: {event['error_type']}: {event['message']}"},
                timeout=5,
            )
        except requests.RequestException as exc:  # alert tidak boleh menjatuhkan pipeline
            log.warning("Webhook alert gagal dikirim: %s", exc)
    return event
