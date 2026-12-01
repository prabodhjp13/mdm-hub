import copy
import json

import pytest

from mdm.core.config import ConfigStore, list_domain_files, load_domain_file, validate_config
from mdm.core.registry import register_survivorship
from mdm.survivorship import survive_attribute


def M(rid, pr, ts, **kw):
    return {"rid": rid, "src_system": rid.split(":")[0], "src_record_id": rid.split(":")[1], "priority": pr,
            "last_updated_ts": ts, "dq_score": 0.5, **kw}


MEMBERS = [M("CKYC:1", 1, "2024-01-01", name="A SHARMA", kyc_verified="N", mobile="111"),
           M("CBS:2", 2, "2024-06-01", name="AMIT SHARMA", kyc_verified="Y", mobile="222"),
           M("LOS:3", 3, "2024-09-01", name="AMIT KUMAR SHARMA", kyc_verified=None, mobile="222")]


def test_chain_stops_when_settled_and_records_lineage():
    v, sysn, rec, rule = survive_attribute(MEMBERS, "name", ["source_priority"])
    assert (v, sysn, rec, rule) == ("A SHARMA", "CKYC", "1", "source_priority")
    v, sysn, _, rule = survive_attribute(MEMBERS, "name", [{"highest_quality": "kyc_verified"}, "source_priority"])
    assert (v, sysn, rule) == ("AMIT SHARMA", "CBS", "highest_quality")


def test_most_recent_most_frequent_most_complete():
    assert survive_attribute(MEMBERS, "mobile", ["most_recent"])[0] == "222"
    assert survive_attribute(MEMBERS, "mobile", ["most_frequent"])[0] == "222"
    assert survive_attribute(MEMBERS, "name", ["most_complete"])[0] == "AMIT KUMAR SHARMA"


def test_nulls_are_skipped_and_all_null_gives_none():
    ms = [M("A:1", 1, None, x=None), M("B:2", 2, None, x="v")]
    assert survive_attribute(ms, "x", ["source_priority"])[0] == "v"
    assert survive_attribute([M("A:1", 1, None, x=None)], "x", ["source_priority"])[0] is None


def test_aggregate_list_ranked_by_frequency():
    v = json.loads(survive_attribute(MEMBERS, "mobile", ["aggregate_list"])[0])
    assert v == ["222", "111"]


def test_steward_override_always_wins():
    v, sysn, _, rule = survive_attribute(MEMBERS, "name", ["source_priority"], override="PINNED")
    assert (v, sysn, rule) == ("PINNED", "STEWARD", "steward_override")


def test_custom_plugin_rule():
    @register_survivorship("longest_digits")
    def longest(cands, attr, arg=None):
        return [max(cands, key=lambda c: len(c[attr]))]
    assert survive_attribute(MEMBERS, "name", [{"custom": "longest_digits"}])[0] == "AMIT KUMAR SHARMA"


def test_tiebreak_is_deterministic():
    ms = [M("B:2", 1, "2024-01-01", x="b"), M("A:1", 1, "2024-01-01", x="a")]
    assert survive_attribute(ms, "x", ["source_priority", "most_recent"])[0] == "a"


# ---- config -------------------------------------------------------------------------------------

@pytest.mark.parametrize("domain", list_domain_files())
def test_every_shipped_domain_config_is_valid(domain):
    assert validate_config(load_domain_file(domain)) == []


def test_seven_domains_ship():
    assert len(list_domain_files()) >= 7


def test_config_validation_catches_mistakes():
    cfg = load_domain_file("customer_individual")
    bad = copy.deepcopy(cfg)
    bad["matching"]["weighted"]["comparisons"][0]["cmp"] = "nope"
    bad["blocking"]["keys"].append(["not_an_attr"])
    bad["matching"]["thresholds"] = {"auto_match": 0.5, "review_low": 0.9}
    bad["survivorship"]["default"] = ["no_such_rule"]
    errs = " | ".join(validate_config(bad))
    assert "nope" in errs and "not_an_attr" in errs and "review_low" in errs and "no_such_rule" in errs
    del bad["golden_id"]
    assert any("golden_id" in e for e in validate_config(bad))


def test_maker_checker_lifecycle(tmp_store):
    cs = ConfigStore(tmp_store)
    cs.bootstrap_from_files(only=["product"])
    assert cs.active_version("product") == 1
    cfg, _ = cs.working("product")
    cfg["matching"]["thresholds"]["auto_match"] = 0.95
    v = cs.save_draft("product", cfg, "alice")
    assert v == 2 and cs.get_active("product")[1] == 1            # pipelines still see v1
    with pytest.raises(PermissionError):
        cs.approve("product", v, "alice")                          # maker cannot approve own change
    cs.submit("product", v, "alice")
    with pytest.raises(PermissionError):
        cs.approve("product", v, "alice")
    with pytest.raises(ValueError):
        cs.activate("product", v, "bob")                           # not approved yet
    cs.approve("product", v, "bob")
    cs.activate("product", v, "bob")
    assert cs.active_version("product") == 2
    cs.activate("product", 1, "bob")                               # rollback
    assert cs.active_version("product") == 1
    assert tmp_store.query("SELECT COUNT(*) n FROM audit_log WHERE action LIKE 'CONFIG_%'").n[0] >= 5


def test_invalid_draft_is_rejected(tmp_store):
    cs = ConfigStore(tmp_store)
    cs.bootstrap_from_files(only=["product"])
    cfg, _ = cs.working("product")
    cfg["blocking"]["keys"] = []
    with pytest.raises(ValueError):
        cs.save_draft("product", cfg, "alice")
