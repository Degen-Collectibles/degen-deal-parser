"""Exact, revocable message grants administered by the deployment operator."""
import hashlib
import json
import re

from sqlmodel import Session, select

from .config import get_settings
from .discord.gmail_financials import _gmail_get, _message_header, access_token_for_gmail_connection
from .models import AppSetting, DiscordMessage, GmailConnection, WatchedChannel

SHARED_MAILBOX = "degencollectiblesllc@gmail.com"


def grant_key(source, mid):
    pattern = {"discord": r"[0-9]{15,22}", "email": r"[0-9a-f]{1,32}"}[source]
    if not re.fullmatch(pattern, mid):
        raise ValueError("Invalid message ID")
    return f"agent_shared:{source}:{mid}"


def fingerprint(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def shared_mail_token(db):
    if get_settings().google_gmail_account.strip().lower() != SHARED_MAILBOX:
        raise ValueError("Shared mailbox configuration mismatch")
    with Session(db.get_bind()) as credentials:
        connection = credentials.exec(select(GmailConnection).where(
            GmailConnection.email_address == SHARED_MAILBOX, GmailConnection.status == "active")).first()
        if not connection:
            raise ValueError("Shared mailbox unavailable")
        token = access_token_for_gmail_connection(credentials, connection)
        if _gmail_get(token, "/users/me/profile", params={"fields": "emailAddress"}).get("emailAddress", "").lower() != SHARED_MAILBOX:
            raise ValueError("Google mailbox identity mismatch")
        credentials.commit()
    return token


def email_excerpt(token, mid):
    msg = _gmail_get(token, f"/users/me/messages/{mid}", params={"format": "full",
        "fields": "id,labelIds,snippet,payload/headers(name,value)"})
    if msg.get("id") != mid or {"TRASH", "SPAM", "DRAFT"}.intersection(msg.get("labelIds", [])):
        return None
    payload = msg.get("payload", {})
    return {"subject": _message_header(payload, "Subject")[:200], "date": _message_header(payload, "Date"),
            "excerpt": str(msg.get("snippet", ""))[:500]}


def review_text(db, source, mid):
    grant_key(source, mid)
    if source == "email":
        excerpt = email_excerpt(shared_mail_token(db), mid)
        if excerpt:
            return json.dumps(excerpt, ensure_ascii=False)
    else:
        msg = DiscordMessage
        row = db.exec(select(msg).join(WatchedChannel, WatchedChannel.channel_id == msg.channel_id)
                      .where(msg.discord_message_id == mid, WatchedChannel.is_enabled.is_(True),
                             msg.is_deleted.is_(False), msg.deleted_at.is_(None))).first()
        if row:
            return row.content
    raise ValueError("Message unavailable for sharing")
