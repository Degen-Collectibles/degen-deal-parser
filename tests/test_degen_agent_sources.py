import hashlib
import json
from datetime import timedelta

from sqlmodel import Session, SQLModel, create_engine

from app import agent_sources
from app.models import AppSetting, DiscordMessage, WatchedChannel, utcnow
from app.tiktok.shop_chat import ShopTools


def test_messages_must_be_individually_shared_current_and_synced(monkeypatch):
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[AppSetting.__table__, DiscordMessage.__table__, WatchedChannel.__table__])
    now = utcnow()
    approved = "100000000000000011"
    secret = "100000000000000012"
    channel = "100000000000000001"
    with Session(engine) as db:
        db.add(WatchedChannel(channel_id=channel))
        rows = [DiscordMessage(discord_message_id=mid, guild_id=channel, channel_id=channel,
                    channel_name="mixed", content=body, created_at=now)
                for mid, body in [(approved, "Orchid restock is Thursday"), (secret, "Orchid owner-only")]]
        db.add_all(rows)
        db.commit()
        tool = ShopTools(db)
        assert tool.discord_search("Orchid")["messages"] == []
        digest = hashlib.sha256(rows[0].content.encode()).hexdigest()
        db.add(AppSetting(key=f"agent_shared:discord:{approved}", value=json.dumps({"digest": digest})))
        db.commit()
        assert [m["text"] for m in tool.discord_search("Orchid")["messages"]] == ["Orchid restock is Thursday"]
        tool.previous_refs = {"discord": [approved, secret]}
        assert len(tool.recheck_shared_records()["discord"]["messages"]) == 1
        for field, value in [("is_deleted", True), ("deleted_at", now)]:
            setattr(rows[0], field, value)
            db.commit()
            assert not tool.discord_search("Orchid")["messages"]
            setattr(rows[0], field, False if field == "is_deleted" else None)
        from sqlmodel import select
        watch = db.exec(select(WatchedChannel)).one()
        watch.is_enabled = False
        db.commit()
        assert not tool.discord_search("Orchid")["messages"]
        watch.is_enabled = True
        rows[0].content = "Orchid revised owner-only record"
        rows[0].edited_at = now + timedelta(seconds=1)
        db.commit()
        assert tool.discord_search("Orchid")["messages"] == []


def test_mail_rechecks_exact_shared_excerpt_and_revocation(monkeypatch):
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[AppSetting.__table__])
    excerpt = {"subject": "dispatch", "date": "", "excerpt": "shared dispatch"}
    encoded = json.dumps(excerpt)
    monkeypatch.setattr(agent_sources, "shared_mail_token", lambda db: "test")
    monkeypatch.setattr(agent_sources, "email_excerpt", lambda token, mid: dict(excerpt))
    with Session(engine) as db:
        tool = ShopTools(db)
        assert tool.email_search("dispatch")["messages"] == []
        grant = AppSetting(key="agent_shared:email:ab", value=json.dumps({
            "digest": agent_sources.fingerprint(encoded), "search_text": encoded}))
        db.add(grant)
        db.commit()
        assert tool.email_search("dispatch")["messages"] == [excerpt]
        tool.previous_refs = {"email": ["ab"]}
        excerpt["excerpt"] = "owner decision"
        assert tool.recheck_shared_records()["email"]["messages"] == []
        db.delete(grant)
        db.commit()
        assert tool.recheck_shared_records()["email"]["messages"] == []


def test_sales_period_and_inventory_access():
    from app.models import ShopifyOrder
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[ShopifyOrder.__table__])
    now = utcnow()
    with Session(engine) as db:
        for status in ("paid", "pending", "refunded"):
            db.add(ShopifyOrder(shopify_order_id=status, order_number=status, financial_status=status,
                   created_at=now, updated_at=now, line_items_json='[{"title":"Box","price":25,"quantity":2}]'))
        db.commit()
        tool = ShopTools(db)
        assert "error" in tool.inventory("Box")
        assert "error" in tool.call_tool("shopify_sales", {"start":now-timedelta(days=45), "end":now})
        sales = tool.shopify_sales(now-timedelta(hours=1), now+timedelta(hours=1))
        assert sales["paid_orders"] == 1
        assert sales["line_item_revenue"] == 50
        assert sales["top_products_by_revenue"][0]["quantity"] == 2


def test_shared_gmail_profile_refresh_and_exclusions(monkeypatch):
    import pytest
    from types import SimpleNamespace
    from app import agent_sharing as sharing
    from app.models import GmailConnection
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[GmailConnection.__table__])
    config = SimpleNamespace(google_gmail_account="someone@example.org")
    monkeypatch.setattr(sharing, "get_settings", lambda: config)
    with Session(engine) as db:
        with pytest.raises(ValueError, match="configuration"):
            sharing.shared_mail_token(db)
        config.google_gmail_account = sharing.SHARED_MAILBOX
        db.add(GmailConnection(email_address=sharing.SHARED_MAILBOX))
        db.commit()
        def refresh(session, conn):
            conn.history_id = "token-refresh-test"
            session.add(conn)
            return "test"
        monkeypatch.setattr(sharing, "access_token_for_gmail_connection", refresh)
        profile = {"emailAddress": "wrong@example.org"}
        monkeypatch.setattr(sharing, "_gmail_get", lambda *a, **kw: profile)
        with pytest.raises(ValueError, match="identity"):
            sharing.shared_mail_token(db)
        profile["emailAddress"] = sharing.SHARED_MAILBOX
        assert sharing.shared_mail_token(db) == "test"
        assert db.get(GmailConnection, 1).history_id == "token-refresh-test"
    for label in ("SPAM", "DRAFT", "TRASH"):
        monkeypatch.setattr(sharing, "_gmail_get", lambda *a, **kw: {"id": "ab", "labelIds": [label]})
        assert sharing.email_excerpt("test", "ab") is None


def test_grant_operator_preview_approve_revoke(monkeypatch, capsys):
    import sys
    import pytest
    from sqlmodel import select
    from app.models import AuditLog
    from scripts import agent_share as cli
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[AppSetting.__table__, AuditLog.__table__])
    monkeypatch.setattr(cli, "engine", engine)
    monkeypatch.setattr(cli, "review_text", lambda *args: "synthetic store buy")
    base = ["agent_share", "discord", "100000000000000011"]
    monkeypatch.setattr(sys, "argv", base)
    cli.main()
    digest = capsys.readouterr().out.splitlines()[-1]
    monkeypatch.setattr(sys, "argv", base + ["--approve", "wrong"])
    with pytest.raises(SystemExit):
        cli.main()
    monkeypatch.setattr(sys, "argv", base + ["--approve", digest])
    cli.main()
    monkeypatch.setattr(sys, "argv", base + ["--revoke"])
    cli.main()
    with Session(engine) as db:
        assert not db.exec(select(AppSetting)).all()
        audits = db.exec(select(AuditLog).order_by(AuditLog.id)).all()
        assert [a.action for a in audits] == ["agent.share.approve","agent.share.revoke"]
        assert all("synthetic store buy" not in a.details_json for a in audits)


def test_inventory_is_shop_data_not_a_private_lookup():
    from app.models import InventoryItem, RolePermission, User
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[m.__table__ for m in (User, RolePermission, InventoryItem)])
    with Session(engine) as db:
        db.add(User(id=7, username="manager", password_hash="x", role="manager"))
        db.add(RolePermission(role="manager", resource_key="ops.inventory.view", is_allowed=True))
        db.add(InventoryItem(barcode="DGN-1", item_type="sealed", game="Pokemon", card_name="Prismatic Evolutions Booster Box",
                             sealed_product_kind="Booster Box", quantity=2, list_price=289.99, cost_basis=200, location=" "))
        db.commit()
        tool = ShopTools(db, user_id=7)
        found = tool.call_tool("inventory", {"query": "booster boxes"})
        assert found["items"][0]["sticker_price"] == 289.99 and found["items"][0]["location"] == "Ungrouped"
        assert "200" not in json.dumps(found)
        # Looking up stock keeps the answer and its arguments, and still allows a draft.
        assert not tool.private_lookup
        assert "error" not in tool.call_tool("prepare_draft", {"product_name": "Prismatic Evolutions Booster Box"})


def test_inventory_answers_only_what_can_be_sold_today():
    from app.models import InventoryItem, RolePermission, User
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine, tables=[m.__table__ for m in (User, RolePermission, InventoryItem)])
    now = utcnow()
    with Session(engine) as db:
        db.add(User(id=7, username="manager", password_hash="x", role="manager"))
        db.add(RolePermission(role="manager", resource_key="ops.inventory.view", is_allowed=True))

        def card(barcode, name, **fields):
            defaults = dict(item_type="single", game="Pokemon", set_name="Scarlet & Violet 151", card_number="199",
                            condition="NM", quantity=1, status="in_stock", list_price=189.99, location="Case A",
                            updated_at=now)
            db.add(InventoryItem(barcode=barcode, card_name=name, **{**defaults, **fields}))

        for i, age in enumerate((3, 10)):
            card(f"DGN-SLAB-{i}", "Lugia V", item_type="slab", grading_company="PSA", grade="10",
                 cert_number=f"8888888{i}", status="sold", quantity=0, sold_at=now - timedelta(days=age))
        card("DGN-HOLD", "Mew ex", status="held")
        card("DGN-ZERO", "Alakazam ex", quantity=0)
        card("DGN-OLD-SALE", "Gengar ex", status="sold", quantity=0, sold_at=now - timedelta(days=20))
        card("DGN-NEW-SALE", "Gengar ex", status="sold", quantity=0, sold_at=now - timedelta(days=5),
             updated_at=now - timedelta(days=30))
        card("DGN-SOLD", "Charizard ex", status="sold", quantity=0, sold_at=now - timedelta(days=2))
        card("DGN-STOCK", "Charizard ex")
        card("DGN-ARCHIVED", "Gengar ex", status="sold", archived_at=now, sold_at=now)
        card("DGN-BOX", "Eevee", item_type="sealed", sealed_product_kind="booster_box", status="sold")
        card("DGN-PACK", "Eevee", item_type="sealed", sealed_product_kind="booster_pack")
        card("DGN-BLANK", "Mimikyu", set_name="", status="sold")
        for i in range(21):
            card(f"DGN-MIM-{i}", "Mimikyu", set_name=None)
        db.commit()
        tool = ShopTools(db, user_id=7)

        group = tool.inventory("Lugia V")["sold_out"][0]
        assert "cert_number" not in group and "barcode" not in group
        assert group["last_sold_pacific"] == tool.inventory("cert 88888880")["sold_out"][0]["last_sold_pacific"]
        assert group["last_sold_pacific"] != tool.inventory("cert 88888881")["sold_out"][0]["last_sold_pacific"]
        held = tool.call_tool("inventory", {"query": "mew ex"})
        assert held["items"] == [] and held["on_hold"][0]["barcode"] == "DGN-HOLD"
        assert "sticker_price" not in held["on_hold"][0]

        zero = tool.call_tool("inventory", {"query": "alakazam"})
        assert zero["items"] == [] and zero["sold_out"][0]["name"] == "Alakazam ex"

        # Only a name search may offer another copy.
        sold_copy = tool.call_tool("inventory", {"query": "DGN-SOLD"})
        assert not sold_copy["items"] and sold_copy["sold_out"][0]["barcode"] == "DGN-SOLD"
        assert tool.inventory("Charizard ex")["items"][0]["barcode"] == "DGN-STOCK"

        # The sold-out date is the latest sale of any copy, not of whichever row came back.
        gengar = tool.call_tool("inventory", {"query": "Gengar ex"})
        assert gengar["sold_out"][0]["last_sold_pacific"] == (now - timedelta(days=5)).astimezone(
            agent_sources.PACIFIC).date().isoformat()
        assert "189" not in json.dumps(gengar["sold_out"])
        box = tool.call_tool("inventory", {"query": "DGN-BOX"})
        assert not box["items"] and box["sold_out"][0]["sealed_product_kind"] == "booster_box"
        copies = tool.call_tool("inventory", {"query": "Mimikyu"})
        assert len(copies["items"]) == 20 and copies["more"] and not copies["sold_out"]

