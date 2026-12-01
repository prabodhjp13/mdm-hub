"""Shared Streamlit helpers: store access, SSO/role handling, PII masking, config-draft helpers."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from mdm.core.config import ConfigStore, list_domain_files, validate_config  # noqa: E402
from mdm.core.masking import mask_frame, mask_record  # noqa: E402
from mdm.core.store import Store  # noqa: E402

ROLES = ["MDM_ADMIN", "MDM_APPROVER", "DATA_STEWARD", "VIEWER"]
# role -> capabilities
CAN = {
    "edit_config": {"MDM_ADMIN"},
    "approve_config": {"MDM_APPROVER"},
    "steward": {"MDM_ADMIN", "DATA_STEWARD"},
    "run_jobs": {"MDM_ADMIN"},
    "unmask": {"MDM_ADMIN", "DATA_STEWARD"},
}


@st.cache_resource
def get_store() -> Store:
    return Store(os.environ.get("MDM_DATA") or None)


def cfg_store() -> ConfigStore:
    return ConfigStore(get_store())


def _sso_identity() -> tuple[str, str] | None:
    """Behind an SSO proxy (Entra ID / LDAP via oauth2-proxy, App Gateway ...) identity arrives in headers.
    Header names are configurable; the proxy must strip any client-supplied copies."""
    try:
        h = st.context.headers
    except Exception:  # noqa: BLE001
        return None
    user = h.get(os.environ.get("MDM_SSO_USER_HEADER", "X-Forwarded-Preferred-Username")) or h.get("X-Forwarded-User")
    groups = (h.get(os.environ.get("MDM_SSO_GROUPS_HEADER", "X-Forwarded-Groups")) or "").split(",")
    if not user:
        return None
    gmap = {g.strip(): g.strip() for g in groups}
    role = next((r for r in ROLES if r in gmap), "VIEWER")
    return user, role


def login() -> tuple[str, str]:
    """Returns (user, role). SSO headers win; otherwise a dev login (disable with MDM_DEV_LOGIN=0)."""
    sso = _sso_identity()
    if sso:
        st.session_state["user"], st.session_state["role"] = sso
    elif os.environ.get("MDM_DEV_LOGIN", "1") == "1":
        with st.sidebar:
            st.caption("DEV LOGIN (replace with SSO)")
            st.session_state["user"] = st.text_input("User", st.session_state.get("user", "alice"))
            st.session_state["role"] = st.selectbox("Role", ROLES, index=ROLES.index(st.session_state.get("role", "VIEWER")))
    else:
        st.error("Not authenticated: SSO headers missing.")
        st.stop()
    with st.sidebar:
        st.write(f"**{st.session_state['user']}** · `{st.session_state['role']}`")
    return st.session_state["user"], st.session_state["role"]


def page(title: str, icon: str = "") -> tuple[str, str]:
    st.set_page_config(page_title=f"{title} · MDM Hub", page_icon=icon or None, layout="wide")
    user, role = login()
    st.title(f"{icon} {title}".strip())
    return user, role


def allowed(role: str, cap: str) -> bool:
    return role in CAN[cap]


def need(role: str, cap: str, msg: str = "") -> bool:
    ok = allowed(role, cap)
    if not ok:
        st.info(msg or f"Your role `{role}` is read-only for this action (needs: {', '.join(sorted(CAN[cap]))}).")
    return ok


def domains() -> list[str]:
    s = get_store()
    db = s.query("SELECT DISTINCT domain FROM mdm_config")["domain"].tolist()
    return sorted(set(db) | set(list_domain_files()))


def pick_domain(key: str = "domain") -> str:
    ds = domains()
    if not ds:
        st.warning("No domains yet – run `python -m mdm.cli init`.")
        st.stop()
    d = st.sidebar.selectbox("Domain", ds, key=key, index=ds.index("customer_individual") if "customer_individual" in ds else 0)
    return d


def working_cfg(domain: str):
    """Draft being edited (or the ACTIVE config to start from)."""
    try:
        return cfg_store().working(domain)
    except LookupError:
        st.warning(f"`{domain}` has no ACTIVE config. Run `python -m mdm.cli init` or finish approving its draft.")
        st.stop()


def save_draft_button(domain: str, cfg: dict, user: str, role: str, label: str = "Save as DRAFT", key: str = "save"):
    errs = validate_config(cfg)
    for e in errs:
        st.error(e)
    if st.button(label, key=key, disabled=bool(errs) or not allowed(role, "edit_config"), type="primary"):
        try:
            v = cfg_store().save_draft(domain, cfg, user)
            st.success(f"Saved as DRAFT v{v}. Test it in the Simulator, then submit it on the Versioning page.")
        except (ValueError, PermissionError) as e:
            st.error(str(e))
    if not allowed(role, "edit_config"):
        st.caption("Read-only: only MDM_ADMIN can edit configuration (maker).")


def show(df: pd.DataFrame, cfg: dict | None, role: str, unmask: bool = False, **kw):
    """Render a frame with sensitive columns masked unless the role may – and chose to – unmask."""
    if cfg is not None and not (unmask and allowed(role, "unmask")):
        df = mask_frame(df, cfg)
    st.dataframe(df, width="stretch", hide_index=True, **kw)


def unmask_toggle(role: str, key: str = "unmask") -> bool:
    if allowed(role, "unmask"):
        return st.sidebar.toggle("Unmask PII", value=False, key=key, help="Audited. Default is masked.")
    return False


def masked_record(rec: dict, cfg: dict, role: str, unmask: bool) -> dict:
    return rec if (unmask and allowed(role, "unmask")) else mask_record(rec, cfg)
