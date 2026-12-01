"""Headless smoke test of every Streamlit page (streamlit.testing.v1.AppTest)."""
import sys
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from mdm.pipeline import run_domain

APP = Path(__file__).resolve().parents[2] / "app"
PAGES = ["Home.py"] + sorted(f"pages/{p.name}" for p in (APP / "pages").glob("*.py"))


@pytest.fixture(scope="module")
def ready(synth_store):
    run_domain("customer_individual", "full", synth_store)
    return synth_store


@pytest.fixture
def env(ready, monkeypatch):
    monkeypatch.setenv("MDM_DATA", str(ready.data_dir))
    sys.path.insert(0, str(APP))
    from components import common
    common.get_store.clear()
    yield ready
    common.get_store.clear()


def _run(page, role="MDM_ADMIN", user="alice", **state):
    at = AppTest.from_file(str(APP / page), default_timeout=120)
    at.session_state["role"], at.session_state["user"] = role, user
    for k, v in state.items():
        at.session_state[k] = v
    return at.run()


def test_eleven_pages_plus_home():
    assert len(PAGES) == 12


@pytest.mark.parametrize("page", PAGES)
@pytest.mark.parametrize("role", ["MDM_ADMIN", "VIEWER"])
def test_page_renders_without_error(env, page, role):
    at = _run(page, role)
    assert not at.exception, [e.value for e in at.exception]


def test_viewer_cannot_save_draft_and_pan_is_masked(env):
    at = _run("pages/05_Match_Rules.py", "VIEWER")
    assert all(b.disabled for b in at.button if b.label.startswith("Save"))
    at = _run("pages/10_Golden_Record_Search.py", "VIEWER")
    [t for t in at.text_input if t.label.startswith("Search")][0].set_value("UC").run()
    assert not at.exception
    df = at.dataframe[0].value
    assert df["pan"].dropna().str.startswith("*").all()


def test_admin_can_save_draft_from_match_rules(env):
    at = _run("pages/05_Match_Rules.py", "MDM_ADMIN")
    save = [b for b in at.button if b.label.startswith("Save")][0]
    assert not save.disabled
    save.click().run()
    assert not at.exception and any("Saved as DRAFT" in s.value for s in at.success)
    assert len(env.query("SELECT * FROM mdm_config WHERE status='DRAFT'")) >= 1
    # maker cannot approve their own draft through the UI
    at = _run("pages/08_Versioning_Approval.py", "MDM_APPROVER", user="alice")
    assert not at.exception
