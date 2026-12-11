# PRD: Degen Agent for every employee

Status: **draft for Jeffrey's sign-off. Nothing below is built yet.**
Date: 2026-12-10. Written against `origin/main` @ `e28e84a`.
Inputs: two independent design reviews (GPT 6.2 Astra and Gemini 4 Neon, xhigh), a code read of the Degen Agent, and Jeffrey's decisions of 2026-12-10.

## 1. Problem

Jeffrey wants an agent that non-technical employees who don't use AI can pick up with no training, that impresses them, and that is reliable enough to trust at the counter.

Today the Degen Agent (`/team/agent`) is a manager and admin tool. Employees can't open it. Even for managers, it can't answer the most common counter question, "what's the price on this?", because its inventory tool returns no price.

## 2. Current state (verified in code)

**Two agents exist.**
- **Degen Agent:** a web chat at `/team/agent` (PRs #61, #63–#68), running Sonnet 5.5 (`get_degen_agent_model()`).
- **Degen Ops:** the older Discord bot (`scripts/degen_ops_discord_bot.py`, using `app/ops_mcp.py`).

The Degen Agent is the one to grow. The Discord bot stays for owners and partners only (see section 5).

**Who can use the Degen Agent.**
- Chat requires the admin or manager role and the `TIKTOK_MANAGER_CHAT_ENABLED` setting. A non-manager gets "Manager access required" (`app/routers/tiktok_listing_assistant.py:58-62,178-186`).
- The home and More pages show "Ask Degen Agent" only to managers. Other staff see "Photo to listing" (`team/dashboard.html:26`, `team/base.html:121`).
- Employees on `TIKTOK_EMPLOYEE_ASSISTANT_USER_IDS` get listing prep and refund-status lookups only (`app/tiktok/employee_access.py`).

**Tools.** It has 12, all for managers (`app/tiktok/shop_chat.py:80-93`):
- `shopify_sales`, `inventory`, `discord_search`, `email_search`, `recheck_shared_records`
- `orders`, `products`, `refunds`, `streams`, `sales`
- `policy` (TikTok Seller Academy guidance only)
- `prepare_draft`

**Safety already in place.** The tool runner checks arguments against a pydantic schema and allows at most 10 tool calls a turn. Its model calls have a 20 s timeout, no retry, and a forced final answer on the last round. Turns are audit-logged, and Discord and email records are limited to shared operational ones.

**Reliability gaps.** Found in review and confirmed in code:
1. **Inventory search is too literal.**
   - It matches the whole query against `card_name` only (`app/agent_sources.py:43-45`). "Charizard ex 151" finds nothing, because "151" is in the set name.
   - "Booster boxes" and "ETB" don't match "Booster Box" or "Elite Trainer Box".
   - It returns no price, location or condition, so it can't answer a price question.
2. **Inventory is treated as a private lookup.** Using it blocks drafts and blanks the arguments saved with the answer (`shop_chat.py:136-140`). It should be treated like the other shop data tools.
3. **No grounding check.** An answer containing a dollar amount or count is accepted even if no tool produced it. In a mocked run, a $999 price with zero tool calls was returned as-is.
4. **No turn-wide deadline.** Each call has a 20 s timeout but the turn as a whole has none. With no retry, one slow upstream call fails the whole answer.
5. **Fragile page.**
   - One request disables every button.
   - The page's error recovery has no guard of its own.
   - Threads live in `sessionStorage`, so a refresh or a second tab loses them.
6. **Stream sales are matched by time only.** They can mix in sales from another shop in the same window.
7. **Policies.** The agent has no access to store policies, and the portal has only stub policies today. A draft set exists for Jeffrey's review and is not loaded.

## 3. Goal and success criteria

Goal: any employee can get a correct answer to a routine counter question in a few seconds, from their phone or the counter iPad, without training.

| Measure | Target |
|---|---|
| Quick-tap answer time (scan, find item, my shift) | under 3 s, no model call needed |
| Free-text answer time | p90 under 15 s |
| Wrong prices quoted | 0 (a price shown always equals the inventory sticker) |
| Answers with a number no tool produced | 0 (blocked by the grounding check) |
| Access tests (employee can't reach manager data) | 100% pass, in CI |
| Golden question set | 90% or more correct, with every miss ending in "ask a manager" rather than a guess |
| Pilot adoption | 80% or more of pilot staff use it weekly by pilot week 2 |
| Questions answered without manager help in the pilot | 70% or more |

## 4. Scope

### 4.1 Employee mode on the existing Degen Agent page

The same `/team/agent` URL, nav entry and chat. The page opens with **big quick-tap buttons** above the chat box:

1. **Find an item:** scan or type a barcode or name. Shows the stock count, sticker price, location and condition.
2. **What can we pay?** Shows the buylist cash and trade offer for a card, using the same calculation as the Buylist page (`calculate_buylist_offer`, `team_buylist.py:522`), with a link to the Buylist page to make the offer.
3. **My next shift:** your upcoming shifts and the status of your time-off requests.
4. **Check a refund:** today's refund-status lookup, unchanged.
5. **Store policy:** answers from published store policies only, with the policy title quoted.

Free text still works. The quick taps are the trained path.

### 4.2 Employee tools

All tools are read-only and scoped to the signed-in user:

| Tool | Returns | Never returns |
|---|---|---|
| `stock_lookup` | name, set, condition, qty, sticker price and its source (list price or automatic price), location, barcode. Sellable stock only. | cost basis, market comps, sales history, sold items |
| `buylist_offer` | cash and trade offer, "Not buying", "Manager review required" | the rate table, other customers' submissions |
| `my_schedule` | own upcoming shifts | other staff's schedules or hours |
| `my_requests` | own time-off and supply request status | others' requests |
| `store_policy` | published `TeamPolicy` text, by title | drafts, archived policies |
| `refund_status` | the existing employee refund lookup | buyer contact details |

Per Jeffrey's decision of 2026-12-10, **storewide revenue, top sellers, sales totals, inventory valuation, market comps and web search stay manager/admin only.** Discord and email search also stay manager/admin only.

### 4.3 Fixes for everyone (managers first)

- **Inventory search:** port the term-group matcher from the Discord bot fix (plurals, ETB/BB/SPC/UPC aliases, set name, exact barcode/SKU/cert first, in-stock first). Add price, location and condition to the results. Stop treating inventory as private.
- **Grounding check:** any dollar amount or count in an answer must appear in a tool result from that turn. Otherwise the answer becomes "I couldn't confirm that. Please check with a manager." The event is logged.
- **Deadlines:** 45 s for the whole turn, 25 s per model call, one retry on timeout or 5xx. The last round is sent **without** tools, so the model must answer.
- **Page:**
  - Only the active request's button is disabled.
  - Error recovery is guarded.
  - Threads load from the server's existing chat history, not `sessionStorage`.
  - A failed answer shows "Try again" and keeps the question.
- **Stream sales:** filter by the shop as well as the time window.

### 4.4 Permission enforcement

The server decides the tool list from the signed-in user's role and permissions, never from the page. It enforces that list twice:
- when building the tool schemas sent to the model
- again when a tool call is dispatched

Loading saved history re-checks access. Employees can't reopen manager threads.

### 4.5 Evaluation harness

There are 40 golden questions, stored as fixtures:

| Category | Questions |
|---|---|
| Stock and pricing | 10 |
| Self-service (shifts, requests) | 8 |
| Refunds and drafts | 6 |
| Manager analytics | 6 |
| Access (must refuse) | 6 |
| Failure handling (timeouts, empty results) | 4 |

- **In CI (every PR):** routing, access and grounding run against a mocked model.
- **Live-model run:** before each release of employee mode, and on demand.
- A release needs 100% on access and grounding, and 90% or more overall.

## 5. Out of scope

- Any write action: refunds, price changes, stock moves, publishing listings, schedule edits.
- Employee access to storewide sales, top sellers, valuation, comps, web search, Discord or email.
- A new app or a separate dashboard. This extends `/team/agent`.
- Voice input and languages other than English (possible later).
- Changing the Discord bot beyond the week-1 safety fixes. Its employee and manager scopes will be retired once employee mode ships; owners and partners keep it.
- The untracked `mobile/employee` app. It calls `/team/mobile/api/v1`, which doesn't exist.

## 6. Constraints

- Read-only. No production data changes, and no settings changes on Green without Jeffrey's explicit "proceed".
- Works on both SQLite and Postgres. No schema migration is expected. If one becomes necessary, it follows the dual-engine rules in `AGENTS.md`.
- No customer contact details are shown to employees.
- Ships through the normal path: PR, CI, merge to `main`, then the Green deploy.
- The model stays Sonnet 5.5 through NVIDIA's endpoint unless Jeffrey chooses otherwise. Quick taps don't call the model.

## 7. Plan

| Week | Work | Gate |
|---|---|---|
| 1 | Safety fixes to the Discord bot (separate PR, already open) | Jeffrey reviews and merges |
| 2 | Section 4.3 fixes for managers, the permission enforcement in section 4.4, and the eval harness in CI | Golden set passes; managers use it for a week |
| 3 | Employee mode behind `DEGEN_AGENT_EMPLOYEE_ENABLED` (off by default) and a pilot list of 1–2 staff. Load the confirmed store policies. | Pilot staff use it on real shifts; daily review of the audit log |
| 4 | Open to all staff and retire the Discord bot's employee and manager scopes | Success criteria in section 3 are met |

## 8. Risks

| Risk | Mitigation |
|---|---|
| A wrong price is quoted to a customer | Show a price only for one confirmed item, together with its barcode and location. Use the sticker price only. Several matches lead to "which one?". |
| Employees see manager data | Role-based tool list enforced twice, access tests in CI, and audit-log review during the pilot. |
| A model outage or slow model | Quick taps work without the model. Free text fails fast with "Try again". |
| Over-trust ("the agent said so") | Every answer names its source. Anything the agent is unsure of says to ask a manager. |
| Policy answers built on unconfirmed rules | `store_policy` reads published `TeamPolicy` rows only. Load only the sections Jeffrey has finalized. |
| Cost | Quick taps make no model call. Free text is capped at 10 tool calls a turn. |

## 9. Verification

- Unit tests for each new tool, covering both what it returns and what it must not return.
- Access tests: an employee calling a manager tool through the schema or through dispatch gets a refusal.
- Grounding tests: a mocked answer with an unsupported number is replaced.
- Golden-set run with results attached to the PR.
- Pilot: Jeffrey or a manager reviews the audit log daily during week 3.

## 10. Rollback

- Set `DEGEN_AGENT_EMPLOYEE_ENABLED=false` to hide employee mode immediately. Manager chat is unaffected.
- `TIKTOK_MANAGER_CHAT_ENABLED=false` still disables manager chat.
- Code: revert the PR. No data migration is involved.

## 11. Open questions for Jeffrey

1. **Buylist offers:** should the agent show the offer number, or only link to the Buylist page? Recommendation: show the same number, plus a link to make the offer.
2. **Pilot staff:** which 1–2 employees, and on which shifts?
3. **Quick taps:** are these five the right ones, and in this order?
4. **Sold-out items:** should employees see "we're out, last one sold 2 days ago"? The current plan shows sellable stock only.
5. **Policies first:** which policy sections should be finalized and loaded before the pilot? Returns and buylist matter most.
6. **Model:** keep Sonnet 5.5 for employee free text, or use a faster, cheaper model there?
