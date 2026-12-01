"""Domain config: load, validate (JSON schema + semantic checks) and versioned store."""
from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from typing import Any

import jsonschema
import yaml

from . import paths
from .registry import COMPARATORS, SURVIVORSHIP, TRANSFORMS
from .store import Store, now

STATUSES = ["DRAFT", "SUBMITTED", "APPROVED", "ACTIVE", "RETIRED"]
BUILTIN_SURV = {"steward_override"}


def load_yaml(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def dump_yaml(cfg: dict) -> str:
    return yaml.safe_dump(cfg, sort_keys=False, allow_unicode=True, width=100)


def schema() -> dict:
    return json.loads(paths.SCHEMA_FILE.read_text(encoding="utf-8"))


def spec(item: Any) -> tuple[str, Any]:
    """Normalise a transform/rule spec: 'trim' -> ('trim', None); {'x': a} -> ('x', a)."""
    if isinstance(item, str):
        return item, None
    (k, v), = item.items()
    return k, v


def attr_names(cfg: dict) -> set[str]:
    """Attribute names plus the derived keys they generate (<attr>_phon, <attr>_tok)."""
    names: set[str] = set()
    for a in cfg["attributes"]:
        names.add(a["name"])
        for dk in a.get("derived_keys", []):
            names.add(f"{a['name']}_{'phon' if spec(dk)[0] == 'phonetic' else 'tok'}")
    return names


def validate_config(cfg: dict) -> list[str]:
    """Returns a list of problems (empty = valid). Schema first, then cross-references."""
    errs = [f"{'/'.join(map(str, e.absolute_path)) or '<root>'}: {e.message}"
            for e in jsonschema.Draft202012Validator(schema()).iter_errors(cfg)]
    if errs:
        return errs
    import mdm.compare  # noqa: F401  (populate registries)
    import mdm.standardise  # noqa: F401
    import mdm.survivorship  # noqa: F401
    known = attr_names(cfg)
    for a in cfg["attributes"]:
        for t in a.get("standardise", []):
            if spec(t)[0] not in TRANSFORMS:
                errs.append(f"attribute {a['name']}: unknown transform '{spec(t)[0]}'")
    base = {k for k in known}
    for key in cfg["blocking"]["keys"]:
        for comp in key:
            c = re.sub(r"_first\d+$", "", comp)
            if c not in base:
                errs.append(f"blocking key component '{comp}' is not an attribute / derived key")
    m = cfg["matching"]
    comps = list(m.get("weighted", {}).get("comparisons", []))
    comps += m.get("probabilistic", {}).get("comparisons", [])
    for r in m.get("deterministic_rules", []):
        comps += r["all"]
    for c in comps:
        if c["attr"] not in base:
            errs.append(f"matching: attribute '{c['attr']}' is not defined")
        if c["cmp"] not in COMPARATORS:
            errs.append(f"matching: unknown comparator '{c['cmp']}'")
    t = m["thresholds"]
    if not t["review_low"] <= t["auto_match"]:
        errs.append("thresholds: review_low must be <= auto_match")
    if m["method"] in ("weighted", "hybrid") and not m.get("weighted"):
        errs.append("method requires a 'weighted' block")
    if m["method"] in ("deterministic", "hybrid") and not m.get("deterministic_rules"):
        errs.append("method requires 'deterministic_rules'")
    surv = cfg["survivorship"]
    chains = [surv.get("default", [])] + [
        (v["rules"] if isinstance(v, dict) else v) for v in surv.get("attributes", {}).values()]
    for chain in chains:
        for r in chain:
            n = spec(r)[0]
            if n not in SURVIVORSHIP and n not in BUILTIN_SURV:
                errs.append(f"survivorship: unknown rule '{n}'")
    for name, v in surv.get("attributes", {}).items():
        src = v.get("from", name) if isinstance(v, dict) else name
        if src not in {a["name"] for a in cfg["attributes"]}:
            errs.append(f"survivorship: attribute '{name}' has no source attribute '{src}'")
    return errs


def load_domain_file(domain: str) -> dict:
    return load_yaml(paths.DOMAINS_DIR / f"{domain}.yaml")


def list_domain_files() -> list[str]:
    return sorted(p.stem for p in paths.DOMAINS_DIR.glob("*.yaml"))


class ConfigStore:
    """Versioned config with maker-checker. Pipelines read only the ACTIVE version."""

    def __init__(self, store: Store):
        self.s = store

    def versions(self, domain: str):
        return self.s.query(
            "SELECT domain, version, status, maker, checker, comment, created_ts, updated_ts "
            "FROM mdm_config WHERE domain=? ORDER BY version DESC", (domain,))

    def _row(self, domain: str, version: int):
        df = self.s.query("SELECT * FROM mdm_config WHERE domain=? AND version=?", (domain, version))
        if df.empty:
            raise KeyError(f"{domain} v{version} not found")
        return df.iloc[0]

    def get(self, domain: str, version: int) -> dict:
        return yaml.safe_load(self._row(domain, version)["yaml"])

    def active_version(self, domain: str) -> int | None:
        df = self.s.query("SELECT version FROM mdm_config WHERE domain=? AND status='ACTIVE'", (domain,))
        return int(df.iloc[0, 0]) if len(df) else None

    def get_active(self, domain: str) -> tuple[dict, int]:
        v = self.active_version(domain)
        if v is None:
            raise LookupError(f"no ACTIVE config for domain '{domain}'. Run `python -m mdm.cli init`.")
        return self.get(domain, v), v

    def working(self, domain: str) -> tuple[dict, int | None]:
        """Latest DRAFT if present, else the ACTIVE config (editing starts from it)."""
        df = self.s.query("SELECT version FROM mdm_config WHERE domain=? AND status='DRAFT' "
                          "ORDER BY version DESC LIMIT 1", (domain,))
        if len(df):
            v = int(df.iloc[0, 0])
            return self.get(domain, v), v
        cfg, _ = self.get_active(domain)
        return copy.deepcopy(cfg), None

    def _next_version(self, domain: str) -> int:
        df = self.s.query("SELECT COALESCE(MAX(version),0) AS v FROM mdm_config WHERE domain=?", (domain,))
        return int(df.iloc[0, 0]) + 1

    def save_draft(self, domain: str, cfg: dict, user: str, comment: str = "") -> int:
        errs = validate_config(cfg)
        if errs:
            raise ValueError("invalid config: " + "; ".join(errs))
        df = self.s.query("SELECT version FROM mdm_config WHERE domain=? AND status='DRAFT' "
                          "ORDER BY version DESC LIMIT 1", (domain,))
        text = dump_yaml(cfg)
        t = now()
        if len(df):  # update the open draft in place (same maker only)
            v = int(df.iloc[0, 0])
            if self._row(domain, v)["maker"] != user:
                raise PermissionError("an open draft belongs to another maker")
            self.s.execute("UPDATE mdm_config SET yaml=?, comment=?, updated_ts=? WHERE domain=? AND version=?",
                           (text, comment, t, domain, v))
        else:
            v = self._next_version(domain)
            self.s.execute("INSERT INTO mdm_config VALUES(?,?,?,?,?,?,?,?,?)",
                           (domain, v, "DRAFT", user, None, text, comment, t, t))
        self.s.audit(user, "CONFIG_SAVE_DRAFT", domain, f"v{v}")
        return v

    def _set_status(self, domain, version, status, user, checker=None):
        self.s.execute("UPDATE mdm_config SET status=?, checker=COALESCE(?,checker), updated_ts=? "
                       "WHERE domain=? AND version=?", (status, checker, now(), domain, version))
        self.s.audit(user, f"CONFIG_{status}", domain, f"v{version}")

    def submit(self, domain: str, version: int, user: str) -> None:
        r = self._row(domain, version)
        if r["status"] != "DRAFT":
            raise ValueError("only DRAFT versions can be submitted")
        self._set_status(domain, version, "SUBMITTED", user)

    def approve(self, domain: str, version: int, user: str) -> None:
        r = self._row(domain, version)
        if r["maker"] == user:
            raise PermissionError("maker-checker: the approver must differ from the maker")
        if r["status"] != "SUBMITTED":
            raise ValueError("only SUBMITTED versions can be approved")
        self._set_status(domain, version, "APPROVED", user, checker=user)

    def reject(self, domain: str, version: int, user: str) -> None:
        r = self._row(domain, version)
        if r["maker"] == user:
            raise PermissionError("maker-checker: the approver must differ from the maker")
        if r["status"] != "SUBMITTED":
            raise ValueError("only SUBMITTED versions can be rejected")
        self._set_status(domain, version, "DRAFT", user, checker=user)

    def activate(self, domain: str, version: int, user: str) -> None:
        r = self._row(domain, version)
        if r["status"] not in ("APPROVED", "RETIRED"):
            raise ValueError("only APPROVED (or previously ACTIVE, for rollback) versions can be activated")
        self.s.execute("UPDATE mdm_config SET status='RETIRED', updated_ts=? WHERE domain=? AND status='ACTIVE'",
                       (now(), domain))
        self._set_status(domain, version, "ACTIVE", user)

    def bootstrap_from_files(self, user: str = "system", only: list[str] | None = None) -> list[str]:
        """Register YAMLs as ACTIVE v1 for domains that have no config yet."""
        done = []
        for d in only or list_domain_files():
            if self.active_version(d) is None and self._next_version(d) == 1:
                cfg = load_domain_file(d)
                errs = validate_config(cfg)
                if errs:
                    raise ValueError(f"{d}: " + "; ".join(errs))
                t = now()
                self.s.execute("INSERT INTO mdm_config VALUES(?,?,?,?,?,?,?,?,?)",
                               (d, 1, "ACTIVE", user, user, dump_yaml(cfg), "initial", t, t))
                self.s.audit(user, "CONFIG_BOOTSTRAP", d, "v1")
                done.append(d)
        return done
