"""Run python -m scripts.agent_share SOURCE MESSAGE_ID on the app host to preview.
Use --approve SHA256 from that preview to share the exact reviewed record with
managers and admins. Use --revoke to remove access immediately.
"""
import argparse
import getpass
import json
import os

from sqlmodel import Session

from app.agent_sharing import fingerprint, grant_key, review_text
from app.db import engine
from app.models import AppSetting, AuditLog


def audit(db, action, key, digest):
    operator = os.getenv("SUDO_USER") or getpass.getuser()
    db.add(AuditLog(action=f"agent.share.{action}", resource_key=key,
                    details_json=json.dumps({"operator": operator, "digest": digest})))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=["discord", "email"])
    parser.add_argument("message_id")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--approve", metavar="SHA256")
    action.add_argument("--revoke", action="store_true")
    args = parser.parse_args()
    key = grant_key(args.source, args.message_id)
    with Session(engine) as db:
        grant = db.get(AppSetting, key)
        if args.revoke:
            if grant:
                audit(db, "revoke", key, json.loads(grant.value)["digest"])
                db.delete(grant)
                db.commit()
            print("Access revoked.")
            return
        content = review_text(db, args.source, args.message_id)
        digest = fingerprint(content)
        if args.approve is None:
            print(json.dumps(content, ensure_ascii=True), digest, sep="\n")
            return
        if args.approve != digest:
            parser.error("The record changed or the digest does not match. Preview it again.")
        value = json.dumps({"digest": digest, "search_text": content if args.source == "email" else ""}, ensure_ascii=False)
        if grant is None:
            grant = AppSetting(key=key)
        grant.value = value
        audit(db, "approve", key, digest)
        db.add(grant)
        db.commit()
        print("Shared the reviewed record.")


if __name__ == "__main__":
    main()
