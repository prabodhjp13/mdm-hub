"""Synthetic Indian-banking data with controlled duplicates and realistic noise.

    python tools/synth_data.py --entities 20000 --dup-rate 0.10          # customer_individual
    python tools/synth_data.py --all --entities 2000                      # every domain (small demo set)

Noise: name variants/typos/initials, day-month swaps in DOB, missing IDs, shared mobiles
(agent numbers), address variations, junk placeholders. Ground truth is written to
data/truth/<domain>_truth.csv (rid,true_id) for precision/recall evaluation.
"""
from __future__ import annotations

import argparse
import random
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mdm.core import paths  # noqa: E402
from mdm.standardise.transforms import gstin_check_char, verhoeff_digit  # noqa: E402

FIRST_M = "RAJESH SURESH RAMESH MAHESH AMIT SUNIL ANIL VIJAY SANJAY MANOJ DEEPAK ASHOK PRAKASH RAHUL ROHIT NITIN VIKRAM ARUN KIRAN SANDEEP PRADEEP HARISH NARESH GANESH MOHAN KARTHIK SURYA ARJUN IMRAN FAIZAL".split()
FIRST_F = "PRIYA ANITA SUNITA KAVITA MEENA SEEMA POOJA NEHA SWATI ANJALI RITU SHILPA LAKSHMI DIVYA SNEHA RADHA GEETA SAVITA NAMITA FATIMA AYESHA".split()
LAST = "SHARMA VERMA GUPTA SINGH KUMAR PATEL SHAH MEHTA JOSHI DESAI IYER NAIR REDDY RAO PILLAI MENON KHAN SHAIKH ANSARI DAS BOSE GHOSH BANERJEE CHATTERJEE MUKHERJEE PANDEY MISHRA TIWARI YADAV CHAUHAN THAKUR KULKARNI DEShMUKH PAWAR JADHAV".upper().split()
MID = "KUMAR KANT CHANDRA PRASAD LAL NATH DEVI RANI".split()
STREETS = ["MG ROAD", "STATION ROAD", "GANDHI NAGAR", "NEHRU STREET", "LAKE VIEW COLONY", "PARK STREET", "MARKET LANE"]
CITIES = [("MUMBAI", 400001), ("PUNE", 411001), ("DELHI", 110001), ("BENGALURU", 560001), ("CHENNAI", 600001),
          ("KOLKATA", 700001), ("HYDERABAD", 500001), ("AHMEDABAD", 380001), ("JAIPUR", 302001), ("LUCKNOW", 226001)]
SYSTEMS = ["CKYC", "CBS", "LOS", "CARDS", "DIGITAL"]
LET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def rl(r, n): return "".join(r.choice(LET) for _ in range(n))
def rd(r, n): return "".join(r.choice("0123456789") for _ in range(n))


def typo(r: random.Random, s: str) -> str:
    if len(s) < 4:
        return s
    i = r.randrange(1, len(s) - 1)
    k = r.choice(["swap", "drop", "dup", "sub"])
    if k == "swap":
        return s[:i] + s[i + 1] + s[i] + s[i + 2:]
    if k == "drop":
        return s[:i] + s[i + 1:]
    if k == "dup":
        return s[:i] + s[i] + s[i:]
    return s[:i] + r.choice(LET) + s[i + 1:]


def make_person(r: random.Random, i: int) -> dict:
    female = r.random() < 0.45
    city, pin = r.choice(CITIES)
    dob = date(1950, 1, 1) + timedelta(days=r.randrange(0, 365 * 55))
    a12 = rd(r, 11)
    return {
        "id": i, "first": r.choice(FIRST_F if female else FIRST_M), "mid": r.choice(MID) if r.random() < 0.4 else "",
        "last": r.choice(LAST), "gender": "F" if female else "M", "dob": dob,
        "pan": rl(r, 3) + "P" + rl(r, 1) + rd(r, 4) + rl(r, 1), "aadhaar": a12 + verhoeff_digit(a12),
        "ckyc": rd(r, 14), "mobile": r.choice("6789") + rd(r, 9), "email": f"{rl(r, 6).lower()}{r.randrange(99)}@gmail.com",
        "addr": f"{r.randrange(1, 300)}, {r.choice(STREETS)}, {city}", "pin": pin + r.randrange(0, 90),
        "city": city,
    }


def person_record(r: random.Random, p: dict, system: str, rec_no: int, noisy: bool) -> dict:
    first, mid, last = p["first"], p["mid"], p["last"]
    if noisy:
        x = r.random()
        if x < 0.15: first = typo(r, first)
        elif x < 0.25: first = first[0]
        elif x < 0.32: last = typo(r, last)
        if mid and r.random() < 0.4: mid = ""
        if r.random() < 0.08: first, last = last, first
    dob = p["dob"]
    dob_s = dob.strftime(r.choice(["%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"]))
    if noisy and r.random() < 0.05 and dob.day <= 12:
        dob_s = date(dob.year, dob.day, dob.month).strftime("%Y-%m-%d")  # day/month swap
    elif noisy and r.random() < 0.03:
        dob_s = "1900-01-01"
    pan = "" if noisy and r.random() < 0.40 else p["pan"]
    aad = "" if noisy and r.random() < 0.55 else p["aadhaar"]
    ck = "" if system == "DIGITAL" or (noisy and r.random() < 0.5) else p["ckyc"]
    mobile = p["mobile"] if not (noisy and r.random() < 0.15) else r.choice("6789") + rd(r, 9)
    if r.random() < 0.01:
        mobile = "9999999999"
    addr = p["addr"] if not noisy or r.random() < 0.5 else p["addr"].replace("ROAD", "RD").replace("STREET", "ST").replace(",", "")
    email = "" if noisy and r.random() < 0.4 else p["email"]
    return {"id": f"{system[:2]}{p['id']:08d}{rec_no}", "pan": pan, "aad": aad, "ckyc": ck, "first": first, "mid": mid,
            "last": last, "dob": dob_s, "mobile": mobile, "email": email, "addr": addr, "pin": str(p["pin"]),
            "gender": p["gender"], "kyc": "Y" if system in ("CKYC", "CBS") and r.random() < 0.9 else "N",
            "ts": (date(2023, 1, 1) + timedelta(days=r.randrange(0, 1000))).isoformat()}


def write_customer(store_dir: Path, n: int, dup_rate: float, seed: int, truth_dir: Path) -> None:
    r = random.Random(seed)
    people = [make_person(r, i) for i in range(n)]
    agents = [r.choice("6789") + rd(r, 9) for _ in range(5)]
    for p in r.sample(people, max(1, n // 200)):  # shared agent mobiles
        p["mobile"] = r.choice(agents)
    for p in r.sample(people, max(1, n // 100)):  # twins/siblings: same surname, address, shared mobile
        q = people[(p["id"] + 1) % n]
        q["last"], q["addr"], q["pin"], q["mobile"] = p["last"], p["addr"], p["pin"], p["mobile"]
    cols = {s: [] for s in SYSTEMS}
    truth = []
    for p in people:
        syss = ["CBS"] if r.random() < 0.85 else r.sample(SYSTEMS, 1)
        if r.random() < 0.55:
            syss += r.sample([s for s in SYSTEMS if s not in syss], r.randint(1, 2))
        dup = r.random() < dup_rate  # an in-system duplicate (same bank, two customer IDs)
        for s in syss:
            for k in range(2 if dup and s == syss[0] else 1):
                rec = person_record(r, p, s, k, noisy=len(syss) > 1 or k > 0 or r.random() < .3)
                cols[s].append(rec)
                truth.append((f"{s}:{rec['id']}", p["id"]))

    def frame(s, idc, mapping):
        rows = []
        for x in cols[s]:
            row = {idc: x["id"]}
            row.update({dst: x[src] for dst, src in mapping.items()})
            rows.append(row)
        return pd.DataFrame(rows)

    common = {"FIRST_NAME": "first", "MIDDLE_NAME": "mid", "LAST_NAME": "last", "DOB": "dob", "GENDER": "gender",
              "ADDRESS": "addr", "PIN": "pin", "LAST_UPDATED_TS": "ts"}
    out = {
        "ckyc_customer": frame("CKYC", "CKYC_NO", {**common, "PAN": "pan", "AADHAAR_REF": "aad", "MOBILE": "mobile",
                                                  "EMAIL": "email", "KYC_VERIFIED": "kyc"}),
        "cbs_customer": frame("CBS", "CUST_ID", {**common, "PAN_NO": "pan", "AADHAAR_REF": "aad", "CKYC_NO": "ckyc",
                                                "MOBILE_NO": "mobile", "EMAIL": "email", "KYC_VERIFIED": "kyc"}),
        "los_applicant": frame("LOS", "APPLICANT_ID", {**common, "PAN": "pan", "MOBILE": "mobile", "EMAIL": "email",
                                                      "KYC_VERIFIED": "kyc"}),
        "cards_customer": frame("CARDS", "CARD_CUST_ID", {**common, "PAN": "pan", "MOBILE": "mobile", "EMAIL": "email",
                                                         "KYC_VERIFIED": "kyc"}),
        "digital_user": frame("DIGITAL", "USER_ID", {**common, "MOBILE": "mobile", "EMAIL": "email",
                                                    "KYC_VERIFIED": "kyc"}),
    }
    for name, df in out.items():
        df.to_csv(store_dir / f"{name}.csv", index=False)
    pd.DataFrame(truth, columns=["rid", "true_id"]).to_csv(truth_dir / "customer_individual_truth.csv", index=False)
    # CBS account feed referencing CBS customers (for the account domain / relationships)
    cbs = out["cbs_customer"]
    accts = []
    for i, cid in enumerate(cbs["CUST_ID"].tolist()):
        for k in range(r.choice([1, 1, 2])):
            accts.append({"ACCT_NO": f"{r.choice(['10','20','30'])}{i:09d}{k}", "CUST_REF": cid,
                          "HOLDER_ROLE": "PRIMARY_HOLDER", "PRODUCT_CODE": r.choice(["SA01", "CA01", "FD01", "HL01", "PL01"]),
                          "BRANCH_SOL": r.choice(["0101", "0102", "0203", "0304"]), "STATUS": "ACTIVE",
                          "LAST_UPDATED_TS": "2024-01-01"})
    pd.DataFrame(accts).to_csv(store_dir / "cbs_account.csv", index=False)
    loan = [{"LOAN_ACCT": f"LN{i:07d}", "ACCT_NO": a["ACCT_NO"], "CUST_REF": a["CUST_REF"], "HOLDER_ROLE": "JOINT_HOLDER",
             "PRODUCT_CODE": "HL01", "BRANCH_SOL": a["BRANCH_SOL"], "STATUS": "ACTIVE", "LAST_UPDATED_TS": "2024-02-01"}
            for i, a in enumerate(accts[::7])]
    pd.DataFrame(loan).to_csv(store_dir / "loans_account.csv", index=False)


def write_reference_domains(d: Path, truth: Path, seed: int, n: int) -> None:
    r = random.Random(seed + 1)
    # --- products -----------------------------------------------------------------
    prods = [("SA01", "SAVINGS ACCOUNT", "GL1001"), ("CA01", "CURRENT ACCOUNT", "GL1002"),
             ("FD01", "FIXED DEPOSIT", "GL2001"), ("HL01", "HOME LOAN", "GL3001"), ("PL01", "PERSONAL LOAN", "GL3002"),
             ("CC01", "CREDIT CARD CLASSIC", "GL4001")]
    pd.DataFrame([{"PRODUCT_CODE": c, "PRODUCT_NAME": n_, "GL_CODE": g, "SCHEME_CODE": f"S{c}", "LAST_UPDATED_TS": "2024-01-01"}
                  for c, n_, g in prods]).to_csv(d / "cbs_product.csv", index=False)
    pd.DataFrame([{"PROD_ID": c, "PRODUCT_NAME": n_.replace("ACCOUNT", "A/C") if r.random() < .5 else n_,
                   "GL_CODE": g, "LAST_UPDATED_TS": "2024-03-01"} for c, n_, g in prods[:4] + [("XX9", "FOREX CARD", "GL9")]]
                 ).to_csv(d / "cards_product.csv", index=False)
    pd.DataFrame([{"ID": c, "TRUTH": c} for c, _, _ in prods]).to_csv(truth / "product_truth.csv", index=False)
    # --- branches -----------------------------------------------------------------
    brs = [(f"HDFC{i:07d}"[:4] + "0" + f"{i:06d}", f"{i:04d}", f"BR{i}", city) for i, (city, _) in enumerate(CITIES, 101)]
    pd.DataFrame([{"IFSC": a, "SOL_ID": s, "MICR": f"{400000 + i:09d}", "BRANCH_NAME": f"{c} MAIN BRANCH",
                   "LAT_LON": f"{19 + i * .5},{72 + i * .3}", "ADDRESS": f"1 MG ROAD {c}", "LAST_UPDATED_TS": "2024-01-01"}
                  for i, (a, s, _, c) in enumerate(brs)]).to_csv(d / "cbs_branch.csv", index=False)
    pd.DataFrame([{"BR_CODE": f"H{i}", "IFSC": a if i % 2 else "", "SOL_ID": s, "BRANCH_NAME": f"{c} MAIN BR.",
                   "LAT_LON": f"{19 + i * .5 + .0001},{72 + i * .3}", "ADDRESS": f"1 MG RD {c}", "LAST_UPDATED_TS": "2024-02-01"}
                  for i, (a, s, _, c) in enumerate(brs)]).to_csv(d / "hrms_branch.csv", index=False)
    # --- employees ------------------------------------------------------------------
    emps = [(f"E{i:05d}", f"{r.choice(FIRST_M + FIRST_F)} {r.choice(LAST)}") for i in range(max(20, n // 50))]
    pd.DataFrame([{"EMP_ID": e, "FULL_NAME": nm, "EMAIL": nm.lower().replace(" ", ".") + "@bank.example",
                   "LAST_UPDATED_TS": "2024-01-01"} for e, nm in emps]).to_csv(d / "hrms_employee.csv", index=False)
    pd.DataFrame([{"RM_ID": f"RM{e[1:]}", "EMP_ID": e if r.random() < .8 else "", "FULL_NAME": typo(r, nm) if r.random() < .3 else nm,
                   "EMAIL": nm.lower().replace(" ", ".") + "@bank.example", "LAST_UPDATED_TS": "2024-04-01"}
                  for e, nm in emps]).to_csv(d / "crm_employee.csv", index=False)
    # --- counterparties ---------------------------------------------------------------
    cps = [(rd(r, 12), brs[r.randrange(len(brs))][0], f"{r.choice(FIRST_M)} {r.choice(LAST)}") for _ in range(max(50, n // 10))]
    pd.DataFrame([{"PAY_ID": f"P{i}", "ACCOUNT_NO": a, "IFSC": f, "VPA": f"{a[:6]}@upi", "BENEFICIARY_NAME": nm,
                   "LAST_UPDATED_TS": "2024-01-01"} for i, (a, f, nm) in enumerate(cps)]).to_csv(d / "payments_counterparty.csv", index=False)
    pd.DataFrame([{"TRADE_ID": f"T{i}", "ACCOUNT_NO": a, "IFSC": f, "VPA": "", "BENEFICIARY_NAME": typo(r, nm),
                   "LAST_UPDATED_TS": "2024-02-01"} for i, (a, f, nm) in enumerate(cps[::3])]).to_csv(d / "trade_counterparty.csv", index=False)
    # --- non-individual customers ------------------------------------------------------
    cos = []
    for i in range(max(30, n // 20)):
        pan = rl(r, 3) + "C" + rl(r, 1) + rd(r, 4) + rl(r, 1)
        g14 = f"27{pan}1Z"[:14]
        cos.append({"name": f"{r.choice(LAST)} {r.choice(['TRADERS', 'INDUSTRIES', 'ENTERPRISES', 'LOGISTICS'])}",
                    "pan": pan, "gstin": g14 + gstin_check_char(g14), "cin": f"U{rd(r, 5)}MH{r.randrange(1990, 2020)}PTC{rd(r, 6)}", "id": i})
    suf = ["PVT LTD", "PRIVATE LIMITED", "PVT. LTD."]
    pd.DataFrame([{"CUST_ID": f"NI{c['id']:06d}", "PAN": c["pan"], "GSTIN": c["gstin"], "CIN": c["cin"],
                   "LEGAL_NAME": f"{c['name']} {r.choice(suf)}", "LAST_UPDATED_TS": "2024-01-01"} for c in cos]).to_csv(d / "cbs_corporate.csv", index=False)
    pd.DataFrame([{"APPLICANT_ID": f"CL{c['id']:06d}", "PAN": c["pan"] if r.random() < .8 else "", "GSTIN": c["gstin"],
                   "CIN": "", "LEGAL_NAME": f"M/S {c['name']} {r.choice(suf)}", "LAST_UPDATED_TS": "2024-05-01"}
                  for c in cos[::2]]).to_csv(d / "los_corporate.csv", index=False)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--entities", type=int, default=5000)
    ap.add_argument("--dup-rate", type=float, default=0.10)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--all", action="store_true", help="also write the other domains")
    ap.add_argument("--out", default=str(paths.DATA_DIR))
    a = ap.parse_args()
    out = Path(a.out)
    (out / "bronze").mkdir(parents=True, exist_ok=True)
    (out / "truth").mkdir(parents=True, exist_ok=True)
    write_customer(out / "bronze", a.entities, a.dup_rate, a.seed, out / "truth")
    if a.all:
        write_reference_domains(out / "bronze", out / "truth", a.seed, a.entities)
    print(f"wrote synthetic bronze data to {out / 'bronze'}")


if __name__ == "__main__":
    main()
