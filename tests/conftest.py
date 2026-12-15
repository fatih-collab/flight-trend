import shutil
from pathlib import Path

import pytest

from flight_pipeline.config import load_settings
from tests.fixtures import build_fixture

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def settings(tmp_path):
    return load_settings(
        data_dir=tmp_path / "data",
        source_dir=tmp_path / "source",
        results_dir=tmp_path / "results",
        chunk_size=40,
        quarantine_max_ratio=0.2,
        min_airport_flights=1,
        backoff_base=0.0,
        min_request_interval=0.0,
        alert_webhook_url=None,
        airport_lookup_path=tmp_path / "data" / "reference" / "airport_id_lookup.csv",
    )


@pytest.fixture
def fixture_info(settings):
    return build_fixture(settings.source_dir)


@pytest.fixture
def clean_info(settings):
    return build_fixture(settings.source_dir, dirty=False)


@pytest.fixture
def real_sample(settings):
    """Sampel asli 3.000 penerbangan (data/sample) disalin ke folder sumber sementara."""
    shutil.copytree(ROOT / "data" / "sample", settings.source_dir)
    return settings.source_dir
