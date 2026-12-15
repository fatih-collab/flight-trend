import json
import subprocess
import sys
from pathlib import Path

import requests

from flight_pipeline import alerts
from flight_pipeline.source import LocalCsvSource

ROOT = Path(__file__).resolve().parent.parent


def test_webhook_receives_alert_and_failure_does_not_crash(settings, monkeypatch):
    s = settings.__class__(**{**settings.__dict__, "alert_webhook_url": "https://example.invalid/hook"})
    sent = {}

    def fake_post(url, json, timeout):
        sent.update(url=url, body=json, timeout=timeout)

    monkeypatch.setattr(requests, "post", fake_post)
    event = alerts.notify_failure(s, "tahap load batch=2015-01", RuntimeError("boom"))
    assert sent["url"] == s.alert_webhook_url and "boom" in sent["body"]["text"] and sent["timeout"] == 5
    assert json.loads((s.logs_dir / "alerts.jsonl").read_text().splitlines()[-1]) == event

    def broken_post(*a, **k):
        raise requests.ConnectionError("webhook mati")

    monkeypatch.setattr(requests, "post", broken_post)
    alerts.notify_failure(s, "ctx", RuntimeError("lagi"))  # tidak boleh melempar error


def test_make_sample_is_reproducible_and_keeps_reference_tables(settings, fixture_info, tmp_path):
    out1, out2 = tmp_path / "s1", tmp_path / "s2"
    for out in (out1, out2):
        subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "make_sample.py"), "--source", str(settings.source_dir),
             "--out", str(out), "--rows", "25", "--seed", "3"],
            check=True, capture_output=True,
        )
    a, b = LocalCsvSource(out1).read_table("flights"), LocalCsvSource(out2).read_table("flights")
    assert len(a) == 25 and a.equals(b)  # seed sama -> sampel sama
    assert len(LocalCsvSource(out1).read_table("airlines")) == 4
    assert len(LocalCsvSource(out1).read_table("airports")) == 8
    assert list(a.columns) == list(LocalCsvSource(settings.source_dir).read_table("flights").columns)
