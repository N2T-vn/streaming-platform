import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from cloudbench.tests.fake_iot import FakeIot, make_pki  # noqa: E402

FARMS = ["DT-TMU-01", "DT-CLA-02"]


@pytest.fixture(scope="session")
def pki(tmp_path_factory):
    directory = tmp_path_factory.mktemp("certs")
    return {"dir": str(directory), **make_pki(directory, FARMS)}


@pytest.fixture
def iot(pki):
    broker = FakeIot(pki)
    yield broker
    broker.close()
