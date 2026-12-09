"""Generate one business date's notices (P10 step 3).

    make sim-notices DATE=2026-03-16          # PDFs/emls + ground truth; faults to sim.fault_log

Documents go to data/sim/notices/<date>/ (what the agent bank "sends"); ground truth goes to a
SEPARATE folder, data/sim/notices_truth/<date>/, which only tests and evals read (in AWS: a bucket
the platform has no credentials for). document_id = SHA-256 of the bytes, the intake key.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from loan_notices import faults, render
from loan_notices.ground_truth import load_loans, notices_for, rng
from tessera_faults import Drawer, FaultLog, load_config

REPO = Path(__file__).resolve().parents[4]
EMAIL_SHARE = 0.10  # a sampling probability, not money
SIMULATOR = "loan_notices"


@dataclass(frozen=True)
class Document:
    document_id: str
    path: Path
    channel: str  # OBJECT_DROP (PDF) or MAILBOX (email)
    notice_type: str
    loan_id: str
    template: int
    fault: dict[str, Any] | None


def _plain(v: object) -> object:
    return str(v) if isinstance(v, Decimal | date) else v


def generate(
    d: date,
    out: Path,
    truth: Path,
    sofr: Decimal = Decimal("0.0530"),
    fault_log: FaultLog | None = None,
    loan_book: Path | None = None,
) -> list[Document]:
    cfg = load_config(REPO / "config" / "sim" / "faults.yaml")
    drawer = Drawer(cfg, d, SIMULATOR)
    docs = []
    for n in notices_for(d, load_loans(loan_book) if loan_book else load_loans(), sofr, cfg.seed):
        key = f"{n.loan_id}|{n.notice_type}"
        faults.inject(n, drawer, key)
        r = rng(cfg.seed, d, key + "|render")
        template = r.randint(1, 5)
        text = render.markup(n.notice_type, n.stated, template)
        is_email = r.random() < EMAIL_SHARE
        data = (
            render.eml(text, f"{render.TITLES[n.notice_type]} {n.loan_id}", d)
            if is_email
            else render.pdf(text)
        )
        doc_id = hashlib.sha256(data).hexdigest()
        path = out / d.isoformat() / f"{doc_id}.{'eml' if is_email else 'pdf'}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        record = {
            "document_id": doc_id,
            "notice_type": n.notice_type,
            "loan_id": n.loan_id,
            "template": template,
            "channel": "MAILBOX" if is_email else "OBJECT_DROP",
            "true": {k: _plain(v) for k, v in n.true.items()},
            "stated": {k: _plain(v) for k, v in n.stated.items()},
            "fault": n.fault,
        }
        (truth / d.isoformat()).mkdir(parents=True, exist_ok=True)
        (truth / d.isoformat() / f"{doc_id}.json").write_text(
            json.dumps(record, indent=2, sort_keys=True)
        )
        if n.fault and fault_log is not None:
            fault_log.record(
                d,
                faults.FAULT,
                SIMULATOR,
                doc_id,
                n.fault["true_value"],
                n.fault["stated_value"],
                {"kind": n.fault["kind"], "field": n.fault["field"], "loan_id": n.loan_id},
            )
        docs.append(
            Document(doc_id, path, record["channel"], n.notice_type, n.loan_id, template, n.fault)
        )
    return docs


def mail(docs: list[Document], host: str = "localhost", port: int = 1025) -> int:
    """Deliver the email notices to the fund's mailbox (Mailpit locally) over SMTP; the PDFs stay
    files for the object drop. The same bytes as on disk, so the content hash matches."""
    import smtplib
    from email import message_from_bytes

    emails = [x for x in docs if x.channel == "MAILBOX"]
    with smtplib.SMTP(host, port) as smtp:
        for x in emails:
            raw = x.path.read_bytes()
            msg = message_from_bytes(raw)
            smtp.sendmail(str(msg["From"]), [str(msg["To"])], raw)
    return len(emails)


def main() -> None:  # pragma: no cover (writes files and, with the sim DSN, the fault log)
    import argparse
    import os

    parser = argparse.ArgumentParser(description="simulated agent-bank loan notices")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--mail", action="store_true", help="also send the emails to Mailpit SMTP")
    args = parser.parse_args()
    dsn = os.environ.get("TESSERA_SIM_DSN")
    log = FaultLog(dsn, load_config(REPO / "config" / "sim" / "faults.yaml").seed) if dsn else None
    docs = generate(
        args.date,
        REPO / "data" / "sim" / "notices",
        REPO / "data" / "sim" / "notices_truth",
        fault_log=log,
    )
    kinds = {k: sum(x.notice_type == k for x in docs) for k in render.TITLES}
    print(
        f"{args.date}: {len(docs)} notices {kinds}; "
        f"emails {sum(x.channel == 'MAILBOX' for x in docs)}; "
        f"faults {sum(x.fault is not None for x in docs)}"
    )
    if args.mail:
        print(f"mailed {mail(docs, os.environ.get('TESSERA_SMTP_HOST', 'localhost'))} emails")


if __name__ == "__main__":
    main()
