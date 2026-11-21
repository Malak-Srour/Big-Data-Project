"""Generate a SYNTHETIC development sample with the exact CFPB CSV layout.

Owner: Malak (data acquisition).

Fallback for ``make_sample.py`` when the real CFPB download is blocked (it was
blocked with HTTP 403 in the environment where the repo was first set up).

What is realistic:
  * the exact 18 CSV column names and order of complaints.csv;
  * Product = "Debt collection" with the CFPB's real sub-product / issue /
    sub-issue vocabulary, response categories, submission channels, tags;
  * US state codes weighted roughly by population, masked 3-digit ZIPs ("770XX"),
    "N/A" for "Consumer disputed?", blank narratives when consent was not given;
  * awkward CSV content (narratives with commas, quotes and line breaks) so the
    Spark reader options are exercised.

What is NOT real:
  * company names are FICTITIOUS (e.g. "Synthetic Recovery Partners LLC") so no
    complaint is attributed to a real firm;
  * narratives are generic placeholder text;
  * frequencies are invented - DO NOT draw any analytical conclusion from this file.

Deterministic (fixed seed), so re-running produces an identical file.

Usage:
    python ingestion/make_synthetic_sample.py [--rows 5000] [--out tests/sample/sample.csv]
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 20261120
DEFAULT_OUT = Path(__file__).resolve().parents[1] / "tests" / "sample" / "sample.csv"

HEADER = [
    "Date received", "Product", "Sub-product", "Issue", "Sub-issue",
    "Consumer complaint narrative", "Company public response", "Company", "State",
    "ZIP code", "Tags", "Consumer consent provided?", "Submitted via",
    "Date sent to company", "Company response to consumer", "Timely response?",
    "Consumer disputed?", "Complaint ID",
]

SUB_PRODUCTS = {
    "I do not know": 30, "Other debt": 18, "Credit card debt": 14, "Medical debt": 12,
    "Telecommunications debt": 7, "Auto debt": 5, "Rental debt": 4,
    "Payday loan debt": 3, "Private student loan debt": 3,
    "Federal student loan debt": 2, "Mortgage debt": 2,
}

ISSUES = {
    "Attempts to collect debt not owed": (38, [
        "Debt is not yours", "Debt was paid", "Debt was result of identity theft",
        "Debt was already discharged in bankruptcy and is no longer owed",
    ]),
    "Written notification about debt": (22, [
        "Didn't receive enough information to verify debt",
        "Didn't receive notice of right to dispute",
        "Notification didn't disclose it was an attempt to collect a debt",
    ]),
    "False statements or representation": (12, [
        "Attempted to collect wrong amount",
        "Impersonated attorney, law enforcement, or government official",
        "Indicated you were committing crime by not paying debt",
        "Told you not to respond to a lawsuit they filed against you",
    ]),
    "Communication tactics": (10, [
        "Frequent or repeated calls",
        "Used obscene, profane, or other abusive language",
        "Called before 8am or after 9pm",
        "You told them to stop contacting you, but they keep trying",
    ]),
    "Took or threatened to take negative or legal action": (9, [
        "Threatened or suggested your credit would be damaged",
        "Threatened to sue you for very old debt",
        "Sued you without properly notifying you of lawsuit",
        "Seized or attempted to seize your property",
    ]),
    "Threatened to contact someone or share information improperly": (5, [
        "Talked to a third-party about your debt", "Contacted your employer",
        "Contacted you after you asked them to stop",
    ]),
    "Electronic communications": (4, [
        "Frequent or repeated emails or text messages",
        "Received unwanted marketing/advertising emails",
        "Didn't receive option to stop electronic communications",
    ]),
}

COMPANIES = {
    "Synthetic Recovery Partners LLC": 14, "Example Credit Services, Inc.": 12,
    "Placeholder Collections Group": 10, "Sample Receivables Management Corp.": 9,
    "Fictional Portfolio Holdings LLC": 8, "Demo Account Resolution Services": 7,
    "Mock Asset Acceptance Co.": 6, "Test Debt Solutions, LLC": 5,
    "Imaginary Financial Recovery Inc.": 5, "Prototype Billing & Collections": 4,
    "Specimen Medical Revenue Services": 4, "Dummy Telecom Collections LLC": 3,
    "Hypothetical Law Group, P.C.": 3, "Model Credit Management LP": 3,
    "Simulated Consumer Accounts Inc.": 2,
}

STATES = {  # weights roughly proportional to population (+ territories / blank)
    "CA": 39, "TX": 30, "FL": 22, "NY": 20, "PA": 13, "IL": 13, "OH": 12, "GA": 11,
    "NC": 11, "MI": 10, "NJ": 9, "VA": 9, "WA": 8, "AZ": 7, "TN": 7, "MA": 7,
    "IN": 7, "MD": 6, "MO": 6, "WI": 6, "CO": 6, "MN": 6, "SC": 5, "AL": 5,
    "LA": 5, "KY": 4, "OR": 4, "OK": 4, "CT": 4, "UT": 3, "NV": 3, "IA": 3,
    "AR": 3, "MS": 3, "KS": 3, "NM": 2, "NE": 2, "ID": 2, "WV": 2, "HI": 1,
    "NH": 1, "ME": 1, "MT": 1, "RI": 1, "DE": 1, "SD": 1, "ND": 1, "AK": 1,
    "DC": 1, "VT": 1, "WY": 1, "PR": 1, "": 1,
}

PUBLIC_RESPONSES = {
    "": 45,
    "Company has responded to the consumer and the CFPB and chooses not to provide a public response": 30,
    "Company believes it acted appropriately as authorized by contract or law": 12,
    "Company disputes the facts presented in the complaint": 5,
    "Company can't verify or dispute the facts in the complaint": 4,
    "Company believes complaint caused principally by actions of third party outside the control or direction of the company": 2,
    "Company believes complaint is the result of an isolated error": 2,
}

COMPANY_RESPONSES = {
    "Closed with explanation": 72, "Closed with non-monetary relief": 14,
    "In progress": 6, "Closed with monetary relief": 4, "Untimely response": 4,
}

SUBMITTED_VIA = {"Web": 88, "Referral": 5, "Phone": 3, "Postal mail": 2, "Email": 1, "Fax": 1}
CONSENT = {"Consent not provided": 45, "Consent provided": 30, "Other": 10, "": 10, "Consent withdrawn": 5}
TAGS = {"": 84, "Older American": 10, "Servicemember": 5, "Older American, Servicemember": 1}

NARRATIVES = [
    "SYNTHETIC SAMPLE TEXT. I received a letter from a collector about an account I do not recognize. "
    "I asked them to validate the debt, but they never sent any documents.",
    "SYNTHETIC SAMPLE TEXT. They call me several times a day, including at work, even after I asked them "
    "to stop.\nI am not sure who the original creditor is.",
    'SYNTHETIC SAMPLE TEXT. The collector said the balance was {XXXX}, but I already paid the "original" '
    "account in full, and I have the receipt.",
    "SYNTHETIC SAMPLE TEXT. A medical bill that my insurance should have covered was sent to collections, "
    "and now it appears on my credit report.\n\nI disputed it twice, with no answer.",
]


def pick(rng: random.Random, weighted: dict):
    return rng.choices(list(weighted), weights=list(weighted.values()), k=1)[0]


def make_row(rng: random.Random, complaint_id: int) -> list[str]:
    received = date(2023, 1, 1) + timedelta(days=rng.randrange(0, 3 * 365))
    sent = received + timedelta(days=rng.choice([0, 0, 0, 0, 1, 1, 2, 3]))
    issue = pick(rng, {k: v[0] for k, v in ISSUES.items()})
    sub_issue = rng.choice(ISSUES[issue][1])
    consent = pick(rng, CONSENT)
    narrative = rng.choice(NARRATIVES) if consent == "Consent provided" else ""
    state = pick(rng, STATES)
    if not state:
        zip_code = ""
    elif rng.random() < 0.15:
        zip_code = f"{rng.randrange(100, 999)}XX"  # 3-digit masked ZIP, as published by CFPB
    else:
        zip_code = f"{rng.randrange(1000, 99999):05d}"
    response = pick(rng, COMPANY_RESPONSES)
    timely = "No" if response == "Untimely response" else ("Yes" if rng.random() < 0.985 else "No")
    return [
        received.isoformat(), "Debt collection", pick(rng, SUB_PRODUCTS), issue, sub_issue,
        narrative, pick(rng, PUBLIC_RESPONSES), pick(rng, COMPANIES), state, zip_code,
        pick(rng, TAGS), consent, pick(rng, SUBMITTED_VIA), sent.isoformat(), response,
        timely, "N/A", str(complaint_id),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a synthetic CFPB Debt collection sample.")
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)

    rng = random.Random(SEED)
    ids = rng.sample(range(6_000_000, 13_000_000), args.rows)
    rows = sorted((make_row(rng, cid) for cid in ids), key=lambda r: r[0], reverse=True)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(HEADER)
        writer.writerows(rows)
    print(f"Wrote {len(rows):,} SYNTHETIC 'Debt collection' rows to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
