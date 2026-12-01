import pandas as pd

from mdm.standardise import transforms as T
from mdm.standardise.engine import apply_chain, eval_derive


def test_phone_normalise():
    assert T.phone_normalise("+91 98765-43211") == "9876543211"
    assert T.phone_normalise("09876543211") == "9876543211"
    assert T.phone_normalise("9999999999") is None      # dummy
    assert T.phone_normalise("0000000000") is None
    assert T.phone_normalise("5123456789") is None      # must start 6-9
    assert T.phone_normalise("12345") is None


def test_pan_default_pattern():
    def ok(v):
        return T.regex_validate(v, "[A-Z]{5}[0-9]{4}[A-Z]")
    assert ok("ABCDE1234F") == "ABCDE1234F"
    assert ok("ABCDE12345") is None and ok("abcde1234f") is None


def test_verhoeff_roundtrip_and_reject():
    base = "23456789012"
    full = base + T.verhoeff_digit(base)
    assert T.checksum_validate(full, "verhoeff") == full
    bad = full[:-1] + str((int(full[-1]) + 1) % 10)
    assert T.checksum_validate(bad, "verhoeff") is None


def test_gstin_checksum():
    g14 = "27ABCDE1234F1Z"
    g = g14 + T.gstin_check_char(g14)
    assert T.checksum_validate(g, "gstin") == g
    assert T.checksum_validate(g14 + ("A" if g[-1] != "A" else "B"), "gstin") is None


def test_luhn():
    assert T.luhn_valid("79927398713")
    assert not T.luhn_valid("79927398710")


def test_name_normalise():
    assert T.name_normalise("Mr. Rajesh Kumar S/O Mohan Lal") == "RAJESH KUMAR"
    assert T.name_normalise("SMT PRIYA  SHARMA") == "PRIYA SHARMA"
    assert T.name_normalise("M/S Acme Traders") == "ACME TRADERS"
    assert T.name_normalise("   ") is None


def test_email_normalise():
    assert T.email_normalise(" Foo.Bar@Gmail.COM ") == "foo.bar@gmail.com"
    assert T.email_normalise("na@test.com") is None
    assert T.email_normalise("noemail@") is None


def test_date_normalise():
    assert T.date_normalise("31/12/1980") == "1980-12-31"
    assert T.date_normalise("1980-12-31") == "1980-12-31"
    assert T.date_normalise("1900-01-01") is None       # placeholder
    assert T.date_normalise("2999-01-01") is None       # future
    assert T.date_normalise("garbage") is None


def test_address_and_pin():
    assert T.address_parse("12, MG Rd., Nr Station") == "12 MG ROAD NEAR STATION"
    assert T.extract_pin("Flat 4, Pune 411001") == "411001"


def test_phonetic_indian_variants():
    a, b = T.phonetic_key("VIJAY KUMAR"), T.phonetic_key("WIJAY KUMAAR")
    assert a == b and a
    assert T.phonetic_key("SHARMA RAJESH") == T.phonetic_key("RAJESH SHARMA")  # order-insensitive


def test_hash_token_is_stable_and_not_plain():
    t = T.hash_token("123456789012")
    assert t == T.hash_token("123456789012") and "123456789012" not in t


def test_invalid_becomes_null_via_chain():
    s = pd.Series(["abcde1234f", "BAD", None])
    out = apply_chain(s, ["trim", "upper", {"regex_validate": "[A-Z]{5}[0-9]{4}[A-Z]"}])
    assert out.tolist() == ["ABCDE1234F", None, None]


def test_derive_concat_ws_skips_nulls():
    df = pd.DataFrame({"FIRST_NAME": ["A", "B"], "MIDDLE_NAME": [None, "M"], "LAST_NAME": ["X", "Y"]})
    assert eval_derive(df, "concat_ws(' ', FIRST_NAME, MIDDLE_NAME, LAST_NAME)").tolist() == ["A X", "B M Y"]
