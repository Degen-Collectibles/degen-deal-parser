import asyncio
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.discord import photo_trade_comparison as shadow
from app.inventory.ai_resolver import resolve_one
from app.display_media import expired_discord_attachment, normalize_attachment_urls_for_row


def answer(**changes):
    values = dict(parsed_type="trade", parsed_amount=None, parsed_payment_method="trade",
                  parsed_cash_direction="none", parsed_items_in=["Card A"], parsed_items_out=["Card B"],
                  needs_review=False)
    return {"_photo_opinion": dict(values, **changes)}


def compare(second):
    primary = answer()
    with patch.object(shadow.parser, "parse_deal_with_ai", return_value=second) as call:
        got = asyncio.run(shadow.compare(primary, "top out bottom in", ["photo"], "", "store-deals"))
    assert call.call_args.args[-1] == shadow.SOL
    assert primary == answer()
    return got


def test_compare_preserves_primary_but_exposes_cash_and_item_differences():
    result = compare(answer(parsed_amount=20, parsed_cash_direction="to_store", parsed_items_in=["Card C"]))
    assert result["status"] == "disagree"
    assert set(result["fields"]) == {"parsed_amount", "parsed_cash_direction", "parsed_items_in"}
    assert result["shadow"]["parsed_amount"] == 20
    assert compare(answer(parsed_items_in=["CARD A"]))["status"] == "agree"
    assert compare({})["status"] == "incomplete"


def test_shadow_scope_and_activation_boundary():
    session = MagicMock()
    session.get.return_value = SimpleNamespace(value="2026-12-07T10:00:00+00:00")
    def allowed(hour, images=("image",), caption="Top out bottom in", channel="store-deals"):
        return shadow.eligible(session, datetime(2026, 12, 7, hour), caption, images, {}, channel)
    assert allowed(10)
    assert not allowed(9)
    assert not allowed(10, images=[])
    assert not allowed(10, caption="Buy for 20")
    assert not allowed(10, channel="financials")
    session.get.return_value = None
    assert not allowed(10)


def test_staff_comparison_bypasses_auto_resolver():
    row = SimpleNamespace(parse_status="review_required", needs_review=True, is_deleted=False,
                          reviewed_at=None, photo_trade_comparison_json='{"status":"disagree"}')
    session = MagicMock()
    session.get.return_value = row
    with patch("app.inventory.ai_resolver._build_context") as build:
        assert resolve_one(session, 123) is None
    build.assert_not_called()


def test_missing_photo_retains_its_position_in_partial_cache():
    first = "https://cdn.discordapp.com/attachments/1/a.jpg"
    second = "https://cdn.discordapp.com/attachments/1/b.jpg"
    import json
    row = SimpleNamespace(id=10, attachment_urls_json=json.dumps([first+"?ex=1", second+"?ex=1"]))
    cached = {"source_keys": [second], "all_urls": ["/attachments/11"], "image_urls": ["/attachments/11"]}
    all_urls, image_urls = normalize_attachment_urls_for_row(row, cached)
    assert all_urls == image_urls == ["/messages/10/attachments/0", "/attachments/11"]
    assert expired_discord_attachment(first+"?ex=1")

def test_rest_recovery_refreshes_message_without_deleting_existing_assets():
    from unittest.mock import AsyncMock
    from app.discord import discord_ingest as ingest

    payload = {"id":"22", "channel_id":"11", "attachments":[{"url":"https://cdn.discordapp.com/a.jpg?fresh",
               "filename":"a.jpg","content_type":"image/jpeg"}]}
    http = AsyncMock()
    http.get.return_value = MagicMock(json=lambda: payload)
    with patch.object(ingest, "get_discord_client", return_value=None), patch.object(
        ingest.settings, "discord_bot_token", "dummy"
    ), patch.object(ingest.httpx, "AsyncClient") as client, patch.object(ingest, "sync_attachment_assets") as sync:
        client.return_value.__aenter__.return_value = http
        assert asyncio.run(ingest.recover_attachment_assets_for_message(channel_id="11", discord_message_id="22", message_row_id=5))
        assert http.get.await_args.args[0] == "https://discord.com/api/v10/channels/11/messages/22"
        assert sync.call_args.args[1][0]["url"] == payload["attachments"][0]["url"]
        assert sync.call_args.kwargs == {"prune": False}
