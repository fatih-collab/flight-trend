import io
import zipfile

import pytest
import requests

from flight_pipeline.retry import RateLimiter, retry
from flight_pipeline.source import TABLE_FILES, KaggleDownloader, LocalCsvSource, SourceError


def test_retry_succeeds_after_transient_failures():
    calls = {"n": 0}
    sleeps = []

    @retry(max_attempts=4, base_delay=1.0, sleep=sleeps.append, jitter=False)
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("putus")
        return "ok"

    assert flaky() == "ok"
    assert calls["n"] == 3
    assert sleeps == [1.0, 2.0]  # exponential backoff


def test_retry_gives_up_and_raises():
    @retry(max_attempts=2, base_delay=0.0, sleep=lambda s: None)
    def always_fail():
        raise TimeoutError("lambat")

    with pytest.raises(TimeoutError):
        always_fail()


def test_rate_limiter_enforces_min_interval():
    t = {"now": 0.0}
    slept = []
    rl = RateLimiter(2.0, clock=lambda: t["now"], sleep=lambda s: (slept.append(s), t.update(now=t["now"] + s)))
    rl.wait()
    t["now"] = 0.5
    rl.wait()
    assert slept == [1.5]


def _zip_bytes(names):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for n in names:
            zf.writestr(n, "a,b\n1,2\n")
    return buf.getvalue()


class FakeResp:
    def __init__(self, status, content=b""):
        self.status_code, self.content = status, content

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def iter_content(self, chunk_size=1):
        for i in range(0, len(self.content), 7):  # potongan kecil, meniru streaming
            yield self.content[i:i + 7]


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), 0

    def get(self, url, **kw):
        self.calls += 1
        assert kw["timeout"][1] > 0  # timeout wajib dipasang
        assert kw["stream"] is True  # berkas besar tidak boleh ditahan di memori
        return self.responses.pop(0)


def _creds(settings):
    return settings.__class__(**{**settings.__dict__, "kaggle_username": "u", "kaggle_key": "k"})


def test_kaggle_download_retries_on_429_then_succeeds(settings, tmp_path):
    sess = FakeSession([FakeResp(429), FakeResp(503), FakeResp(200, _zip_bytes(TABLE_FILES.values()))])
    names = KaggleDownloader(_creds(settings), session=sess, sleep=lambda x: None).download(tmp_path / "dl")
    assert sess.calls == 3
    assert sorted(names) == sorted(TABLE_FILES.values())
    assert not (tmp_path / "dl" / "_download.zip").exists()  # berkas zip sementara dibersihkan


def test_kaggle_download_rejects_missing_credentials(settings, tmp_path):
    with pytest.raises(SourceError):
        KaggleDownloader(settings).download(tmp_path)


def test_kaggle_download_rejects_zip_slip(settings, tmp_path):
    sess = FakeSession([FakeResp(200, _zip_bytes(["../evil.csv"]))])
    with pytest.raises(SourceError):
        KaggleDownloader(_creds(settings), session=sess, sleep=lambda x: None).download(tmp_path / "dl")


def test_kaggle_download_rejects_incomplete_dataset(settings, tmp_path):
    sess = FakeSession([FakeResp(200, _zip_bytes(["flights.csv"]))])
    with pytest.raises(SourceError, match="tidak lengkap"):
        KaggleDownloader(_creds(settings), session=sess, sleep=lambda x: None).download(tmp_path / "dl")


def test_kaggle_download_does_not_retry_auth_errors(settings, tmp_path):
    sess = FakeSession([FakeResp(401)])
    with pytest.raises(SourceError):
        KaggleDownloader(_creds(settings), session=sess, sleep=lambda x: None).download(tmp_path / "dl")
    assert sess.calls == 1


def test_local_source_reads_in_chunks(settings, fixture_info):
    src = LocalCsvSource(settings.source_dir, chunk_size=25)
    chunks = list(src.iter_chunks("flights"))
    assert len(chunks) > 1
    assert sum(len(c) for c in chunks) == fixture_info["flights"]


def test_local_source_missing_file_has_clear_error(tmp_path):
    with pytest.raises(SourceError, match="tidak ditemukan"):
        LocalCsvSource(tmp_path).path("flights")
