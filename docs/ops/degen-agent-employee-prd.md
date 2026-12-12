# PRD: Degen Agent for every employee

Status: **open questions answered by Jeffrey on 2026-12-11 (section 11). Week 1 is PR #72. Week 2 is built (section 7.1) and waiting for review.**
Date: 2026-12-10, updated 2026-12-11. Written against `origin/main` @ `e28e84a`.
Inputs: two independent design reviews (GPT 6.2 Astra and Gemini 4 Neon, xhigh), a code read of the Degen Agent, and Jeffrey's decisions of 2026-12-10 and 2026-12-11.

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
| Adoption | 80% or more of staff use it weekly within two weeks of employee launch |
| Questions answered without manager help after launch | 70% or more |

## 4. Scope

### 4.1 Employee mode on the existing Degen Agent page

The same `/team/agent` URL, nav entry and chat. The page opens with **big quick-tap buttons** above the chat box:

1. **Find an item:** scan or type a barcode or name. Shows the stock count, sticker price, location and condition. If it's sold out, it says "Sold out, last one sold <date>" (from `sold_at`), with no price.
2. **What can we pay?** Shows the buylist cash and trade offer for a card, using the same calculation as the Buylist page (`calculate_buylist_offer`, `team_buylist.py:522`) so the numbers always match, with a link to the Buylist page to make the offer.
3. **My next shift:** your upcoming shifts and the status of your time-off requests.
4. **Check a refund:** today's refund-status lookup, unchanged.
5. **Store policy:** answers from published store policies only, with the policy title quoted.

Free text still works. The quick taps are the trained path.

### 4.2 Employee tools

All tools are read-only and scoped to the signed-in user:

| Tool | Returns | Never returns |
|---|---|---|
| `stock_lookup` | name, set, condition, qty, sticker price and its source (list price or automatic price), location, barcode. Sold-out matches are listed after sellable stock as "sold out" with the date the last one sold. | cost basis, market comps, sales history, any price for a sold-out item |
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

Managers and admins get a **"See what employees see"** switch. It narrows their tools to the employee set for that chat, so they can pilot employee mode themselves. It can only narrow access, never widen it.

### 4.5 Evaluation harness

The suite has 34 fixtures. Eight additional self-service questions are planned for week 3.

| Category | Questions |
|---|---|
| Stock and pricing | 11 |
| Self-service (shifts, requests) | 8 |
| Refunds and drafts | 6 |
| Manager analytics | 7 |
| Access (must refuse) | 6 |
| Failure handling (timeouts, empty results) | 4 |

- **In CI (every PR):** routing, access and grounding run against a mocked model.
- **Live-model run:** before each release of employee mode, and on demand.
- A release needs 100% on access and grounding, and 90% or more overall.
- The gate is only assessed on a full run. A run limited to one case or category reports results but never "release gate met".
- The live run checks what the model actually said (the price, the refusal, "sold out"), not just what the tools returned. A correct answer withheld as unconfirmed blocks a live release. Withholding made-up numbers needs a model that makes them up, so that part of grounding is proven by the mocked run.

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
| 3 | Quick taps and employee tools ship to **managers and admins first**, who pilot employee mode with the "See what employees see" switch. Employee access stays off (`DEGEN_AGENT_EMPLOYEE_ENABLED=false`). Load the first batch of store policies (section 11). | Managers use it on real shifts; daily review of the audit log |
| 4 | Turn on `DEGEN_AGENT_EMPLOYEE_ENABLED` for all staff, load the remaining policies, and retire the Discord bot's employee and manager scopes | Success criteria in section 3 are met |

### 7.1 Week 2 as built

Built as planned:
- Inventory search: the term-group matcher, price, location and condition, and sold-out dates.
- Inventory is no longer treated as a private lookup.
- The grounding check, with every withheld answer logged.
- Time limits: 45 s per turn, 25 s per model call, one retry.
- Page fixes:
  - Only the chat's own buttons wait for an answer.
  - Error recovery is guarded.
  - Saved chats are listed from the server, and a new tab resumes a chat from the last two hours.
  - There's a "Try again" button.
- Stream sales: see "Review fixes" below. They count the whole shop, not one shop ID.
- The role-based tool list, enforced on both the schemas and dispatch, and re-checked when a saved chat reopens.
- The golden set, run in CI.

Where it differs from the plan above:
- **Last round.** The final model call still lists the tools, with `tool_choice="none"`, and its tool requests are never run. Removing the tools entirely risks the model endpoint rejecting a conversation that already contains tool calls.
- **Golden set.** 34 of the 42 questions are in place. The 8 self-service questions need the week-3 employee tools.
- **"See what employees see".** The server side is built: a chat can be narrowed to fewer tools, never widened. The switch on the page ships in week 3, with the employee tools it switches to.

### 7.2 Review fixes (second review, 2026-12-11)

Three reviewers (Astra 6.3, Gemini 4 Neon, Fable 5.2) re-read PRs #72 and #73. These changes came out of it.

Discord bot (PR #72):
- **Employee scope is 3 tools:** the manifest, saved memory and price lookup. Product sales by name (TikTok and Shopify) moved to the storewide scope, because each returns a ranked list of everything sold.
- **Employee price lookup** shows one price: the sticker, or the automatic price when there's no sticker, with a note saying which. The separate list and automatic price fields were removed.
- **Inventory search** matches whole words, not parts of words: "bb" no longer matches "bubble", and "151" no longer matches "1510". Accents are folded, so "pokemon" finds "Pokémon". Barcode, UPC and cert number match exactly. Results put sellable stock first and then the newest, on Postgres as well as SQLite.
- **"Today" sales** start at midnight Pacific on every channel. TikTok used a rolling 24 hours.

Degen Agent (PR #73):
- **Stream sales count the whole shop.** Orders store TikTok's numeric shop ID, but the connected-shop row can hold a different ID for the same shop. Filtering by it dropped our own orders, so the filter was removed. This matches how the rest of the app counts TikTok sales. The result also gives `not_paid_orders`.
- **Inventory answers only what can be sold today:**
  - Items on hold are listed separately as reserved, without a price, and are never offered as available.
  - Items with quantity 0 count as sold.
  - A search that finds a sold copy also looks up in-stock copies of the same card.
  - "Sold out" means no copy is for sale. The date shown is the latest sale across all copies.
- **Grounding check:**
  - Counts and dollar amounts are matched separately, using the field names in the tool results (`gmv` is money; `paid_orders` is a count).
  - IDs, barcodes, card numbers, dates, times and grades are ignored.
  - "$1.2k", "1,234 dollars", "USD 50" and "**$5**" are all read as amounts.
  - Earlier behavior, superseded by section 7.4. Figures from earlier in the same chat counted as evidence, including dollar amounts and counts in the user's questions and earlier answers, and the tool results kept from the last three turns. A bare number in a question, like the "151" in a set name, doesn't. Section 4.3 said "from that turn", but follow-up questions like "and yesterday?" need the earlier figures.
- **Time limit:** the turn keeps 12 s for the final answer. Model calls and lookups stop early when that reserve is reached. A lookup that would run into it is skipped, and the model is told so. If a model call runs out of time, the turn still makes one last call without tools to get an answer.
- **Access:** inactive users get no tools and can't open saved chats. The saved-chat list hides chats the user can no longer open. An unknown scope is treated as manager, never as employee.
- **Page:** a slow saved chat can't overwrite a newer chat, and a new chat started during a slow answer is usable right away. The send button waits until the saved chat has loaded. A chat error is not cleared by the editor's own messages.
- **Golden gate:** see section 4.5.

### 7.3 Follow-up review (2026-12-11)

- Search streams candidates until enough actual matches are found. Unicode dashes separate words. A grading company and grade must match the slab. Exact identifiers use indexed equality first. Employee price results require positive stock with an in-stock or listed status.
- A sold barcode can lead to copies of the same game, sealed product kind and card identity. Blank and missing set names agree. Inventory groups copy and sale checks across products, excludes archived sales and flags partial lists.
- The answer check distinguishes product labels, durations and explicit currency. A percentage, unknown numeric field or incomplete saved number cannot prove a price. Counts use a noun or a count label. This remains a check on values, not proof that a value belongs to the right item.
- Two early model timeouts still leave a final call without tools. New chat releases a pending history load immediately. Background requests cannot overwrite the current notice.
- Every live case requires an answer assertion. Regression tests reject reversed availability and claims that the agent completed a refund. The live run remains separate from the scripted suite.

### 7.4 Verified shop answers (2026-12-11)

**Problem and current state.** Checking the wording of generated replies misses invented quantities and can mistake a set name for a number of items. Matching an amount anywhere in the chat cannot establish which item it belongs to.

**Scope and success criteria.** The model chooses authorized lookups. For inventory, TikTok products, orders, returns, streams and sales, and Shopify sales, the server builds the visible facts and plain transcript from the same current results. Never use a question or history as evidence for a price. Show ambiguous matches individually. Link sellable inventory to its item. Show held and sold items without prices. Preserve source links, currency, partial coverage and sync warnings. Use the exact cert field for standalone certificate requests. Keep unsent messages and failed retries in their original chat during this tab session.

**Constraints and exclusions.** Existing permissions and private-record retention still apply. No schema changes, employee rollout, new store policies, checkout changes, publication or refund actions. Policy and communication summaries remain prose. Cards represent lookup-time snapshots. They cannot guarantee the model chose the right records or time range.

**Plan and verification.** Test slab filters, price-to-barcode pairing, invented answers, refusal wording, sold status, retries, card rendering and switching chats. Run the full suite and the isolated live evaluation on synthetic fixtures. Review both branches before any pilot. Compare the returned records with the question during the pilot.

**Rollback and open question.** Revert the branch changes in reverse order if needed. Previous clients can display the plain transcript. No data migration is needed. Use pilot feedback to decide which additional fields and follow-up actions would help staff.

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

## 11. Decisions (Jeffrey, 2026-12-11)

| # | Question | Decision |
|---|---|---|
| 1 | Show the buylist offer in the agent? | **Yes.** Show the same number as the Buylist page, plus a link to make the offer. |
| 2 | Who pilots it? | **Managers and admins**, using the "See what employees see" switch. Employees get it after the pilot. |
| 3 | Quick taps | **The five in section 4.1, in that order.** |
| 4 | Show sold-out items to employees? | **Yes.** Shown as "sold out" with the date the last one sold. No price. |
| 5 | Which policies load first? | Delegated to Claude. **First batch, before the pilot:** When to Get a Manager, Buylist & Trade-Ins, Pricing & Checkout, Returns & Refunds, Card Condition Grading. These are the counter questions the agent will get most. **Second batch, before employee launch:** the rest. |
| 6 | Which model for typed questions? | Asked for a recommendation. **Keep Sonnet 5.5.** Quick taps don't call a model, so typed questions are low volume and accuracy matters more than cost. After the pilot, run the golden set against a faster, cheaper model and switch only if it scores the same. |
