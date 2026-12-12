"""Present shop facts using only typed, authorized results from the current turn."""
from datetime import datetime
from math import isfinite
from zoneinfo import ZoneInfo

PACIFIC = ZoneInfo("America/Los_Angeles")


def _count(value, noun):
    return f"{value} {noun}" + ("" if value == 1 else "s")


def _money(value, currency="USD"):
    if value is None:
        return "Amount unavailable"
    try:
        value = float(value)
    except (ValueError, TypeError):
        return "Amount unavailable"
    if not isfinite(value):
        return "Amount unavailable"
    prefix = "$" if currency == "USD" else f"{currency or 'Currency unknown'} "
    return f"{prefix}{value:,.2f}"


def _time(value):
    if not value:
        return "unknown"
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(PACIFIC).strftime("%b %d, %Y %I:%M %p %Z")


def _card(kind, title, metric, *lines):
    return {"kind": kind, "title": str(title), "metric": str(metric),
            "lines": [str(line) for line in lines if line]}


def _inventory(data):
    for group in ("items", "on_hold", "sold_out"):
        for row in data[group]:
            identity = " · ".join(str(row[k]) for k in (
                "game", "set", "number", "sealed_product_kind", "variant", "grade",
                "condition", "language") if row.get(k))
            if group == "sold_out":
                date = row.get("last_sold_pacific")
                yield _card(group, row["name"], "Sold out", identity,
                            f"Last sold {date} Pacific" if date else "Last sale unavailable")
            elif group == "on_hold":
                yield _card(group, row["name"], "On hold · Not for sale", identity, row["barcode"])
            else:
                price = row.get("sticker_price")
                card = _card("inventory", row["name"], _money(price) if price is not None else "Check sticker",
                             identity, f"{row['quantity']} available · {row['location']}", row["barcode"],
                             row["price_source"])
                if row.get("inventory_id"):
                    card["inventory_id"] = row["inventory_id"]
                yield card


def _sales(tool, data, args):
    window = f"{_time(data['start'])} to {_time(data['end_exclusive'])}"
    count = data["paid_orders"]
    paid = _count(count, "paid order")
    if tool == "shopify_sales":
        yield _card(tool, "Shopify · Paid line sales", _money(data["line_item_revenue"]),
                    paid, window, "Before discounts and refunds. Partially refunded orders excluded.")
        ranking = data["top_products_by_revenue"]
    else:
        title = "TikTok Shop · Paid GMV"
        if args.get("stream_id"):
            title += " during stream " + args["stream_id"] + " · Whole shop"
        yield _card(tool, title, _money(data["gmv"]), window,
                    f"{paid} · {data['not_paid_orders']} unpaid · {_count(data['total_items'], 'item')}",
                    f"Average order {_money(data['aov'])}" if count else None,
                    f"{_count(data['refund_count'], 'refund')} · {data['refund_rate']}%")
        ranking = data["top_sellers"]
    channel = "Shopify" if tool == "shopify_sales" else "TikTok"
    for row in ranking[:5]:
        units = row.get("qty", row.get("quantity"))
        yield _card("seller", row["title"], _money(row["revenue"]),
                    f"{_count(units, 'unit')} · {channel}",
                    row.get("variant"))


def _records(tool, data, args):
    if tool == "inventory":
        yield from _inventory(data)
    elif tool in ("sales", "shopify_sales"):
        yield from _sales(tool, data, args)
    elif tool == "streams":
        for row in data["streams"]:
            yield _card(tool, row.get("title") or "Livestream", _money(row.get("gmv")),
                        "TikTok-reported stream GMV", _time(row.get("start_time")), row.get("id"))
    elif tool == "orders":
        count = data["matching_count"]
        status = args.get("status") or "All statuses"
        yield _card("order_count", "TikTok orders", _count(count, "order"),
                    status.replace("_", " ").capitalize(), args.get("order_id"),
                    f"From {_time(args['start'])}" if args.get("start") else None,
                    f"Until {_time(args['end'])}" if args.get("end") else None)
        for row in data["orders"]:
            yield _card(tool, f"Order {row['id']}", (row["status"] or "Unknown").replace("_", " ").capitalize(),
                        "Subtotal " + _money(row["subtotal"], row["currency"]), row["payment"], row["fulfillment"],
                        *(f"{item['quantity']} × {item['title']}" for item in row["items"]))
    elif tool == "refunds":
        kinds = data["matching_count_by_kind"]
        sync = data["sync"]
        yield _card("case_count", "Open cases" if args["open_only"] else "Matching cases",
                    f"{_count(kinds['returns'], 'return')} · {_count(kinds['cancellations'], 'cancellation')}",
                    f"Sync {sync['state']} · Last success {_time(sync['last_success'])}",
                    "Check Seller Center before taking action.")
        for row in data["cases"]:
            yield _card(tool, f"{row['kind'].title()} {row['id']} · Order {row['order_id']}",
                        (row["status"] or "Unknown").replace("_", " ").capitalize(),
                        _money(row["amount"], row["currency"]),
                        "Outside the current sync window" if row["outside_sync_lookback"] else None)
    elif tool == "products":
        for row in data["products"]:
            yield _card(tool, row["title"], "Active" if row["status"] == "ACTIVATE" else row["status"] or "Unknown",
                        row["id"], row.get("category"))


def verified_reply(calls, results):
    """Return the plain transcript and the same facts for visual rendering."""
    cards, notes, empty = [], [], {}
    streams = {call["arguments"].get("stream_id") for call in calls if call["tool"] == "sales"} - {None, ""}
    for call, data in zip(calls, results, strict=True):
        tool, args = call["tool"], call["arguments"]
        if tool not in {"orders", "refunds", "products", "inventory", "sales", "shopify_sales", "streams"}:
            continue
        if data.get("error"):
            notes.append(f"Could not verify {tool.replace('_', ' ')}. Check the source page.")
            continue
        if tool == "streams" and streams:
            data = {**data, "streams": [r for r in data["streams"] if str(r.get("id")) in streams], "more": False}
        rows = list(_records(tool, data, args))
        if not rows:
            empty[tool] = ("No match in inventory. Check the barcode or ask a manager." if tool == "inventory"
                           else f"No matching {tool} in the available records.")
        # Aliases often resolve to the same barcode on separate model calls.
        if tool == "inventory":
            rows = [row for row in rows if row not in cards]
        if data.get("more") or len(rows) + len(cards) > 40:
            notes.append("Partial results. Narrow the search to see more.")
        cards.extend(rows[:40 - len(cards)])
    inventory = [row for row in cards if row["kind"] in {"inventory", "sold_out", "on_hold"}]
    if len(inventory) > 1:
        notes.append("Several matches. Check the set and barcode before quoting a price.")
    for tool, message in empty.items():
        if not (inventory if tool == "inventory" else any(row["kind"] == tool for row in cards)):
            notes.append(message)
    if not cards and not notes:
        return None
    lead = " ".join(dict.fromkeys(notes))
    lines = [" · ".join([c["title"], c["metric"], *c["lines"]]) for c in cards]
    return {"answer": "\n".join(filter(None, [lead, *lines])), "cards": cards, "notice": lead}
