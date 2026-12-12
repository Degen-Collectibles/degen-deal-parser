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
            if row.get("cert_number"):
                identity += f" · Cert {row['cert_number']}"
            if group == "sold_out":
                date = row.get("last_sold_pacific")
                yield _card(group, row["name"], row.get("copy_status", "Sold out"), identity,
                            row["barcode"] if row.get("copy_status") else None,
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
        counts = data["order_counts"]
        breakdown = " · ".join(f"{n} {status}" for status, n in counts.items() if status != "paid")
        yield _card(tool, title, _money(data["gmv"]), window,
                    f"{paid} · {_count(data['total_items'], 'item')}", breakdown,
                    f"Average order {_money(data['aov'])}" if count else None)
        ranking = data["top_sellers"]
    channel = "Shopify" if tool == "shopify_sales" else "TikTok"
    for row in ranking[:5]:
        units = row.get("qty", row.get("quantity"))
        yield _card("seller", row["title"], _money(row["revenue"]),
                    f"{_count(units, 'unit')} · {channel}",
                    row.get("variant"), window)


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
                    "Order or case: " + ", ".join(args["ids"]) if args.get("ids") else None,
                    args.get("kind", "").capitalize(),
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


def _scope(args):
    return ", ".join(str(args[key]) for key in (
        "query", "search", "stream_id", "order_id", "status", "kind", "ids", "start", "end"
    ) if args.get(key))


def _source_notes(tool, data):
    if tool == "policy":
        yield "Seller Academy guidance as of " + data["verified_on"] + ":"
        for doc in data["sources"]:
            yield doc["guidance"]
    elif tool == "recheck_shared_records":
        if not {"discord", "email"}.intersection(data):
            yield "No prior shared records available to recheck."
        for key in ("discord", "email"):
            if key in data:
                yield from _source_notes(key + "_search", data[key])
    elif tool in ("discord_search", "email_search"):
        label = "Discord" if tool == "discord_search" else "Email"
        if data.get("error"):
            yield f"Could not check shared {label} records. Try again."
            return
        messages = data.get("messages", [])
        if not messages:
            yield f"No matching shared {label} records."
        for message in messages[:3]:
            title = message.get("channel") or message.get("subject") or label
            yield f"{label} ({title}): {message.get('text') or message.get('excerpt', '')}"
        if len(messages) > 3 or data.get("more") or data.get("more_candidates"):
            yield f"Showing partial {label} results."


def verified_reply(calls, results, failures=(), *, list_streams=False):
    """Render each lookup separately. Only a successful identical retry resolves an error."""
    cards, notes = [], []
    pairs = list(zip(calls, results, strict=True))
    shop = {"orders", "refunds", "products", "inventory", "sales", "shopify_sales", "streams"}
    # If one source is down, retain the other authorized excerpts alongside the error.
    shared = {"email_search", "discord_search", "recheck_shared_records"}
    mixed = bool(shared.intersection(failures)) or any(
        call["tool"] in shop or data.get("error") or
        (call["tool"] == "recheck_shared_records" and
         any(data.get(key, {}).get("error") for key in ("discord", "email")))
        for call, data in pairs)
    stream_ids = {call["arguments"]["stream_id"] for call, data in pairs
                  if call["tool"] == "sales" and call["arguments"].get("stream_id") and not data.get("error")}
    if list_streams and stream_ids:
        # Reserve space for the requested sales before the cached session list.
        pairs.sort(key=lambda pair: pair[0]["tool"] == "streams")
    multiple = sum(call["tool"] == "inventory" for call in calls) > 1
    for index, (call, data) in enumerate(pairs):
        tool, args = call["tool"], call["arguments"]
        scope = _scope(args)
        suffix = f" ({scope})" if scope else ""
        if data.get("error"):
            if not any(c["tool"] == tool and c["arguments"] == args and not r.get("error")
                       for c, r in pairs[index + 1:]):
                notes.append(f"Could not verify {tool.replace('_', ' ')}{suffix}. Check the source page.")
            continue
        if tool not in shop:
            if mixed:
                notes.extend(_source_notes(tool, data))
            continue
        if tool == "streams" and stream_ids and not list_streams:
            selected = [r for r in data["streams"] if str(r.get("id")) in stream_ids]
            if selected:
                data = {**data, "streams": selected, "more": False}
        rows = list(_records(tool, data, args))
        if not rows:
            label = "No match in inventory" if tool == "inventory" else f"No matching {tool}"
            notes.append(f"{label}{suffix}. Check the search details.")
        for row in rows:
            if tool == "inventory" and multiple:
                match = next((c for c in cards if c["kind"] == row["kind"] and
                              c["lines"][:-1] == row["lines"] and c["metric"] == row["metric"]
                              and c["title"] == row["title"]), None)
                if match:
                    continue
                row["lines"].append("Search: " + scope)
            if row not in cards:
                if len(cards) >= 40:
                    notes.append(f"Partial results{suffix}. Narrow the search to see more.")
                    break
                cards.append(row)
        if data.get("more"):
            notes.append(f"Partial results{suffix}. Narrow the search to see more.")
    if cards or notes:
        if "separate_draft" in failures:
            notes.append("No draft was saved. Start a separate listing request after searching shared records.")
        notes.extend(f"{name.replace('_', ' ').capitalize()} lookup failed. Try again." for name in failures if name != "separate_draft")
    inventory = [row for row in cards if row["kind"] in {"inventory", "sold_out", "on_hold"}]
    if len(inventory) > 1:
        notes.append("Several matches. Check the set and barcode before quoting a price.")
    if not cards and not notes:
        return None
    lead = " ".join(dict.fromkeys(notes))
    lines = [" · ".join([c["title"], c["metric"], *c["lines"]]) for c in cards]
    return {"answer": "\n".join(filter(None, [lead, *lines])), "cards": cards, "notice": lead}
