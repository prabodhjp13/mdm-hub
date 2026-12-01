import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tools"))


@pytest.fixture
def tmp_store(tmp_path):
    from mdm.core.store import Store
    return Store(tmp_path)


@pytest.fixture(scope="module")
def synth_store(tmp_path_factory):
    """A small synthetic bank (all domains) with ACTIVE configs registered."""
    import synth_data
    from mdm.core.config import ConfigStore
    from mdm.core.store import Store
    d = tmp_path_factory.mktemp("mdm")
    store = Store(d)
    synth_data.write_customer(store.bronze_dir, 400, 0.10, 11, store.truth_dir)
    synth_data.write_reference_domains(store.bronze_dir, store.truth_dir, 11, 400)
    ConfigStore(store).bootstrap_from_files()
    return store
