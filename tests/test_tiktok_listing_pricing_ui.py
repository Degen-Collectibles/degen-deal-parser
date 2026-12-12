"""Browser regressions using real listing HTML/JS/CSS and isolated API responses.

Run with a Playwright Chromium install; no app server or external requests needed.
"""
import copy
import re
from datetime import datetime, timezone
from pathlib import Path

import pytest
from jinja2 import ChoiceLoader, DictLoader, Environment, FileSystemLoader
from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
BASE = '/tiktok/products/assistant'
# The manager chat creates IDs with crypto.randomUUID, which needs a secure
# context. http://localhost qualifies; every request is still fulfilled locally.
AGENT = 'http://localhost/team/agent'
RETRY_TEXT = 'The shop assistant could not complete this turn. You can retry your message.'


def render_listing(**context):
    # Navigation itself is outside this feature; the sidebar include is stubbed.
    env = Environment(loader=ChoiceLoader([DictLoader({'_linear_sidebar.html': ''}), FileSystemLoader(ROOT / 'app/templates')]))
    return env.get_template('tiktok_listing_assistant.html').render(csrf_token='test-only', **context)


@pytest.fixture(scope='module')
def browser():
    with sync_playwright() as p:
        browser = p.chromium.launch()
        yield browser
        browser.close()


def sample_draft():
    return dict(id='test', version=1, status='draft', updated_at='2026-09-11T12:00:00Z',
        fields=dict(product_name='Destined Rivals Booster Box', language='English', price='100.00', price_mode='0',
                    quantity='10', fulfillment_mode='both', title='Test product', description='One box.', attributes={}),
        selected_product=dict(external_id='624679', name='Destined Rivals Booster Box'),
        assets=dict(source='/source.png'), missing_defaults=[],
        defaults=dict(sources=dict(price=dict(label='TCGPlayer Market via TCGTracking', amount='100.00',
            language='English', product_name='Destined Rivals Booster Box', looked_up_at='2026-09-11T12:00:00Z',
            url='https://www.tcgplayer.com/product/624679'))))


@pytest.fixture
def ui(browser, request):
    context = browser.new_context(viewport={'width':390, 'height':844})
    page = context.new_page()
    errors = []
    page.on('pageerror', lambda e: errors.append(str(e)))
    state = {'draft': sample_draft(), 'market': '100.00', 'late_edit': False,
             'games': [{'id': 'catalog:86', 'name': 'Gundam Card Game', 'category_ids': ['86']}],
             'game_warning': '', 'searches': [],
             'chats': {}, 'chat_requests': [], 'chat_error': '', 'chat_hold': False,
             'chat_reply': {'answer': 'Done.', 'sources': {}}}
    # Variants: False = listing only, True = staff assistant, 'manager' = manager
    # reviewing a handoff, 'agent' = manager with the Degen Agent chat enabled.
    variant = getattr(request, 'param', False)
    html = render_listing(employee_assistant=variant, manager_chat=variant == 'agent',
        current_user={'role': 'manager' if variant in ('manager', 'agent') else 'employee'})

    def respond(route):
        from urllib.parse import urlparse
        path = urlparse(route.request.url).path
        if path in ('/', '/team/agent'):
            return route.fulfill(body=html, content_type='text/html')
        if path.startswith('/static/'):
            return route.fulfill(path=ROOT / 'app' / path.lstrip('/'))
        if path == '/source.png':
            return route.fulfill(status=204)
        if path == BASE + '/drafts':
            result = state['draft'] if route.request.method == 'POST' else {'drafts':[{'id':'test', 'title':'Test draft', 'status':'draft'}]}
        elif path == BASE + '/refund-status':
            state['refund_ids'] = route.request.post_data_json['ids']
            result = {'sync': state.get('sync', {'state': 'failed', 'last_success': None}),
                      'matches': {key: state.get('matches', {}).get(key, []) for key in state['refund_ids']}}
        elif path == BASE + '/chat' and route.request.method == 'GET':
            # Same contract as shop_chat.conversations(): saved chats, most recent first.
            saved = sorted((item for item in state['chats'].items() if item[1]['turns']),
                           key=lambda item: item[1]['updated'], reverse=True)
            result = {'conversations': [{'conversation': cid, 'updated': chat['updated'],
                      'title': chat['turns'][0]['question'][:80], 'turns': len(chat['turns'])} for cid, chat in saved]}
        elif path == BASE + '/chat' or path.startswith(BASE + '/chat/'):
            # Same response contract as shop_chat.visible(), one transcript per conversation ID.
            posted = route.request.post_data_json if route.request.method == 'POST' else None
            conversation = posted['conversation'] if posted else path.rsplit('/', 1)[1]
            if not posted and state.get('history_error'):
                return route.fulfill(status=503, json={'detail': state['history_error']})
            result = state['chats'].setdefault(conversation, {'version': 0, 'last_request': None, 'turns': []})
            if not posted and state.get('history_hold'):
                # Leave the saved chat loading until the test releases it.
                state['history_release'] = lambda body=copy.deepcopy(result): (
                    route.fulfill(status=503, json={'detail': state['late_error']})
                    if state.get('late_error') else route.fulfill(json=body))
                return
            if posted:
                state['chat_requests'].append(posted)
                if state['chat_error']:
                    return route.fulfill(status=503, json={'detail': state['chat_error']})
                if state.get("fail_later"):
                    state["chat_release"] = lambda: route.fulfill(status=503, json={"detail": RETRY_TEXT})
                    return
                result['turns'].append({'question': posted['message'], **state['chat_reply']})
                result.update(version=result['version'] + 1, last_request=posted['request_id'],
                              updated=datetime.now(timezone.utc).isoformat())
                if state.get("lost_response"):
                    state["chat_release"] = lambda: route.fulfill(status=503, json={"detail": RETRY_TEXT})
                    return
                if state['chat_hold']:
                    # Leave the request pending until the test releases it.
                    state['chat_release'] = lambda body=copy.deepcopy(result): route.fulfill(json=body)
                    return
        elif path == BASE + '/packaging':
            result = {'presets':[]}
        elif path == BASE + '/games':
            result = {'games': state['games'], 'warning': state['game_warning']}
        elif path == BASE + '/drafts/test/search':
            request = route.request.post_data_json
            state['searches'].append(request)
            game = next((g for g in state['games'] if g['id'] == request['game']), {'id': request['game'], 'name': request['game']})
            state['draft'].update(search_game=game, search_query=request['query'], candidates=state.get('candidates', []))
            result = state['draft']
        elif path == BASE + '/drafts/test':
            result = state['draft']
        elif path == BASE + '/drafts/test/submit':
            state['submission'] = route.request.post_data_json
            result = state['draft']
        elif path == BASE + '/drafts/test/save':
            state['draft']['fields'].update(route.request.post_data_json['fields'])
            state['draft']['version'] += 1
            result = state['draft']
        elif path == BASE + '/drafts/test/select':
            state['draft']['fields'].update(product_name='Another Booster Box', price='', price_mode='')
            state['draft']['selected_product'].update(external_id='123', name='Another Booster Box')
            state['draft']['defaults']['sources'] = {}
            result = state['draft']
        elif path == BASE + '/drafts/test/autofill':
            # Backend retention is tested through actual endpoints separately.
            if state['draft']['defaults']['sources'].get('price'):
                state['draft']['defaults']['sources']['price']['amount'] = state['market']
            state['draft']['version'] += 1
            result = state['draft']
            if state['late_edit']:
                page.eval_on_selector('#listing-price', "el => {el.value='177.77'; el.dispatchEvent(new Event('input', {bubbles:true}));}")
        else:
            errors.append('Unexpected request: ' + path)
            return route.abort()
        return route.fulfill(json=copy.deepcopy(result))

    # Page-level fixtures take precedence over the isolation harness guard.
    # Every response is fulfilled locally or aborted; no network is permitted.
    page.route('**/*', respond)
    def open_draft():
        page.goto('http://listing.test/')
        # Drafts render before the initialization task finishes loading presets.
        expect(page.locator('#draft-list button')).to_be_visible()
        expect(page.locator('#new-draft')).to_be_enabled()
        page.locator('#draft-list button').click()
        expect(page.locator('#listing-price')).to_be_visible()
        expect(page.locator('#listing-price')).to_be_enabled()
    state['open'] = open_draft
    yield page, state
    assert not errors
    context.close()


def test_draft_buttons_wait_for_initial_setup(ui):
    page, _ = ui
    draft_button = page.locator('#draft-list button')
    disabled_during_setup = []

    def finish_packaging(route):
        disabled_during_setup.append(draft_button.is_disabled())
        route.fulfill(json={'presets': []})

    packaging_url = f'**{BASE}/packaging'
    page.route(packaging_url, finish_packaging, times=1)
    with page.expect_response(packaging_url):
        page.goto('http://listing.test/')

    assert disabled_during_setup == [True]
    draft_button.click()
    expect(page.locator('#listing-price')).to_be_visible()


def button(page, percent):
    return page.locator(f'[data-price-adjustment="{percent}"]')


@pytest.mark.parametrize('width', [390, 1440])
def test_other_game_search_persists_exact_game_and_product_query(ui, width):
    page, state = ui
    page.set_viewport_size({'width': width, 'height': 900})
    state['open']()
    page.locator('[data-step="1"]').click()
    page.locator('#search-game').select_option('other')
    expect(page.locator('#other-game-picker')).to_be_visible()
    page.get_by_label('Search for a game', exact=True).fill('Gundam')
    page.get_by_label('Search for a game', exact=True).press('Enter')
    expect(page.locator('#catalog-game')).to_have_value('catalog:86')
    page.locator('#search-query').fill('Newtype Rising booster pack')
    page.locator('#search-products').click()
    expect(page.locator('#search-products')).to_be_enabled()
    assert state['searches'][-1]['game'] == 'catalog:86'
    assert state['searches'][-1]['query'] == 'Newtype Rising booster pack'
    state['open']()
    page.locator('[data-step="1"]').click()
    expect(page.locator('#search-game')).to_have_value('other')
    expect(page.locator('#catalog-game')).to_have_value('catalog:86')
    expect(page.locator('#search-query')).to_have_value('Newtype Rising booster pack')
    assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')


def test_unknown_game_and_catalog_outage_leave_manual_path_available(ui):
    page, state = ui
    state['open']()
    page.locator('[data-step="1"]').click()
    page.locator('#search-game').select_option('other')
    page.locator('#search-query').fill('Random booster pack')
    page.locator('#search-products').click()
    expect(page.locator('#notice')).to_contain_text('choose its catalog')
    assert not state['searches']
    state['games'] = []
    state['game_warning'] = 'Game catalog is unavailable right now.'
    page.locator('#game-query').fill('Random game')
    page.locator('#find-games').click()
    expect(page.locator('#game-search-status')).to_contain_text('unavailable')
    expect(page.locator('#game-search-status')).to_contain_text('enter details manually')
    expect(page.locator('#source')).to_be_enabled()


@pytest.mark.parametrize('game', ['Riftbound', 'Dragon Ball Super: Fusion World'])
def test_primary_games_are_direct_choices_and_use_exact_search_value(ui, game):
    page, state = ui
    state['open']()
    page.locator('[data-step="1"]').click()
    page.locator('#search-game').select_option(game)
    expect(page.locator('#other-game-picker')).to_be_hidden()
    page.locator('#search-query').fill('Origins booster pack')
    page.locator('#search-products').click()
    expect(page.locator('#search-products')).to_be_enabled()
    assert state['searches'][-1]['game'] == game


def test_unlisted_ai_game_is_visible_in_other_picker_not_pokemon(ui):
    page, state = ui
    state['draft']['identification'] = {'name': 'Gundam pack', 'game': 'Gundam Card Game', 'search_query': 'Newtype Rising pack', 'confidence': 'high', 'uncertainties': []}
    state['open']()
    page.locator('[data-step="1"]').click()
    expect(page.locator('#search-game')).to_have_value('other')
    expect(page.locator('#game-query')).to_have_value('Gundam Card Game')
    expect(page.locator('#search-query')).to_have_value('Newtype Rising pack')


def test_adjustments_use_market_not_current_price_and_manual_survives_reload(ui):
    page, state = ui
    state['open']()
    price = page.locator('#listing-price')
    expect(button(page, 0)).to_have_attribute('aria-pressed', 'true')
    for percent, expected in [(5,'105.00'), (10,'110.00'), (10,'110.00'), (5,'105.00'), (0,'100.00')]:
        button(page, percent).click()
        expect(price).to_have_value(expected)
    price.fill('123.45')
    expect(page.locator('#price-state')).to_contain_text('Custom price')
    expect(button(page, 0)).to_have_attribute('aria-pressed', 'false')
    page.locator('#save-draft').click()
    expect(page.locator('#save-draft')).to_be_enabled()
    state['open']()
    expect(price).to_have_value('123.45')
    expect(page.locator('#price-state')).to_contain_text('Custom price')
    # A manual price equal to market remains explicitly custom too.
    price.fill('100.00')
    page.locator('#save-draft').click()
    expect(page.locator('#save-draft')).to_be_enabled()
    state['open']()
    expect(button(page, 0)).to_have_attribute('aria-pressed', 'false')


def test_refresh_preserves_price_then_intentional_adjustment_uses_new_market(ui):
    page, state = ui
    state['open']()
    button(page, 5).click()
    page.locator('#edit-details summary').click()
    state['market'] = '200.00'
    page.locator('#refresh-defaults').click()
    expect(button(page, 5)).to_be_enabled()
    expect(page.locator('#market-reference')).to_contain_text('$200.00')
    expect(page.locator('#listing-price')).to_have_value('105.00')
    expect(page.locator('#price-state')).to_contain_text('Custom price')
    button(page, 10).focus()
    page.keyboard.press('Enter')
    expect(page.locator('#listing-price')).to_have_value('220.00')
    expect(page.locator('#allocation-summary')).to_contain_text('Live Rip at $220.00')
    page.locator('#edit-details summary').click()
    page.locator('[data-field="rip_price"]').fill('180.00')
    button(page, 5).click()
    expect(page.locator('#allocation-summary')).to_contain_text('Shipped Sealed at $210.00')
    expect(page.locator('#allocation-summary')).to_contain_text('Live Rip at $180.00')


def test_late_defaults_response_does_not_discard_unsaved_price(ui):
    page, state = ui
    state['open']()
    state['late_edit'] = True
    page.locator('#edit-details summary').click()
    page.locator('#refresh-defaults').click()
    expect(page.locator('#refresh-defaults')).to_be_enabled()
    expect(page.locator('#listing-price')).to_have_value('177.77')
    expect(page.locator('#price-state')).to_contain_text('Custom price')
    page.locator('#save-draft').click()
    expect(page.locator('#save-draft')).to_be_enabled()
    assert state['draft']['fields']['price'] == '177.77'


@pytest.mark.parametrize('fault', ['missing','zero','nan','wrong-language','wrong-product','unverified'])
def test_unverified_market_disables_adjustments_but_keeps_manual_price(ui, fault):
    page, state = ui
    source = state['draft']['defaults']['sources']['price']
    if fault == 'missing':
        state['draft']['defaults']['sources'] = {}
    else:
        key, value = {'zero':('amount','0'), 'nan':('amount','NaN'), 'wrong-language':('language','French'),
                      'wrong-product':('product_name','Other box'), 'unverified':('label','TCGPlayer Low')}[fault]
        source[key] = value
    state['draft']['fields']['price'] = ''
    state['open']()
    for percent in [0,5,10]:
        expect(button(page, percent)).to_be_disabled()
    expect(page.locator('#market-reference')).to_contain_text('enter a price manually')
    expect(page.locator('#market-reference')).not_to_contain_text('$0.00')
    page.locator('#listing-price').fill('89.99')
    page.locator('#save-draft').click()
    expect(page.locator('#save-draft')).to_be_enabled()
    for percent in [0,5,10]:
        expect(button(page, percent)).to_be_disabled()
    expect(page.locator('#listing-price')).to_have_value('89.99')


@pytest.mark.parametrize('width', [320,375,390,430,1280])
def test_price_placement_accessibility_and_expanded_details_fit(ui, width):
    page, state = ui
    page.set_viewport_size({'width':width, 'height':900})
    state['open']()
    price = page.get_by_label('Price (USD)', exact=True)
    expect(price).to_be_visible()
    assert page.locator('#edit-details [data-field="price"]').count() == 0
    assert page.locator('[data-field="quantity"]').evaluate('el => el.closest("label").nextElementSibling.className') == 'listing-price'
    for percent in [0,5,10]:
        bounds = button(page, percent).bounding_box()
        assert bounds['height'] >= 44
    page.locator('#edit-details summary').click()
    page.locator('#category').evaluate("el => {el.add(new Option('An extremely long category name '.repeat(20), 'test')); el.value='test';}")
    assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
    assert price.evaluate('el => getComputedStyle(el).fontSize') == ('16px' if width <= 700 else '15px')
    for selector in ['#listing-price', '#category', '[data-field="weight"]', '#preset-name']:
        bounds = page.locator(selector).bounding_box()
        assert bounds and bounds['x'] >= 0 and bounds['x'] + bounds['width'] <= width


@pytest.mark.parametrize('market,expected5,expected10', [('434.63','456.36','478.09'), ('0.10','0.11','0.11')])
def test_adjustments_round_to_cents(ui, market, expected5, expected10):
    page, state = ui
    state['draft']['defaults']['sources']['price']['amount'] = market
    state['open']()
    button(page, 5).click()
    expect(page.locator('#listing-price')).to_have_value(expected5)
    button(page, 10).click()
    expect(page.locator('#listing-price')).to_have_value(expected10)


def test_new_product_does_not_inherit_unsaved_price(ui):
    page, state = ui
    state['draft']['candidates'] = [{'name':'Another Booster Box', 'image_url':'', 'external_id':'123'}]
    state['open']()
    page.locator('#listing-price').fill('177.77')
    # Select an already-returned candidate, exercising the actual select handler.
    page.locator('[data-panel="1"]').evaluate('el => el.hidden=false')
    page.locator('#candidates button').click()
    expect(page.locator('#listing-price')).to_be_enabled()
    expect(page.locator('#listing-price')).to_have_value('')
    expect(button(page, 5)).to_be_disabled()


def test_large_adjustment_cannot_exceed_price_limit(ui):
    page, state = ui
    state['draft']['defaults']['sources']['price']['amount'] = '999999.99'
    state['open']()
    expect(button(page, 0)).to_be_enabled()
    expect(button(page, 5)).to_be_disabled()
    expect(button(page, 10)).to_be_disabled()
    page.locator('#listing-price').fill('500.00')
    expect(page.locator('#listing-price')).to_have_value('500.00')

@pytest.mark.parametrize("ui", [True], indirect=True)
def test_employee_conversation(ui):
    page, state = ui
    state["candidates"] = [{"name": "Origins Booster Pack", "language": "English"},
                           {"name": "Origins Booster Box", "language": "English"}]
    page.goto("http://listing.test/")
    question = page.locator("#assistant-message")
    log = page.get_by_role("log")

    def ask(text):
        question.fill(text)
        question.press("Enter")

    ask("List pending refunds")
    expect(log).to_contain_text("Paste the order IDs")
    ask("123456789012345678\n987654321098765432")
    expect(log).to_contain_text("No matching case")
    assert state["refund_ids"] == ["123456789012345678", "987654321098765432"]
    ask("Which are still pending?")
    expect(log.get_by_text("123456789012345678 · No matching", exact=False)).to_have_count(2)
    expect(log).to_contain_text("Results may be incomplete")
    ask("Refund status for INVALID-ID?")
    expect(log.get_by_text("Paste the order IDs", exact=False)).to_have_count(2)
    expect(log.get_by_text("123456789012345678 · No matching", exact=False)).to_have_count(2)
    ask("Make a listing for Origins")
    expect(log).to_contain_text("Which game")
    ask("Riftbound")
    expect(log).to_contain_text("2. Origins Booster Box")
    ask("Use the booster box")
    expect(log).to_contain_text("Prepared Another Booster Box")
    assert log.get_by_role("link").last.get_attribute("href").endswith("?draft=test")
    expect(page.locator("#submit-listing")).to_be_hidden()


@pytest.mark.parametrize("ui", ["manager"], indirect=True)
def test_manager_reviews_matches_again_on_employee_handoff(ui):
    page, state = ui
    state["draft"]["duplicates"] = [
        {"id": "200", "title": "Booster box", "status": "ACTIVE"},
        {"id": "100", "title": "Booster pack", "status": "ACTIVE"},
    ]
    # Legacy drafts could have a previously checked flag of unknown provenance.
    state["draft"]["fields"]["duplicates_confirmed"] = True
    page.goto("http://listing.test/?draft=test")
    page.locator('[data-step="3"]').click()
    checkbox = page.locator('[data-field="duplicates_confirmed"]')
    expect(checkbox).to_be_visible()
    expect(checkbox).not_to_be_checked()
    checkbox.check()
    page.locator('[data-field="review_confirmed"]').check()
    page.locator("#submit-listing").click()
    expect(page.locator("#submit-listing")).to_be_enabled()
    assert state["submission"]["reviewed_duplicate_ids"] == ["100", "200"]

@pytest.mark.parametrize("ui", [True], indirect=True)
def test_cancellation_and_pending_followup_do_not_select_from_open_draft(ui):
    page, state = ui
    state["draft"]["candidates"] = [{"name": "Other product", "language": "English"}]
    page.goto("http://listing.test/?draft=test")
    question = page.locator("#assistant-message")
    log = page.get_by_role("log")

    def ask(text):
        question.fill(text)
        question.press("Enter")

    expect(page.locator("#save-draft")).to_be_enabled()
    ask("1")
    expect(log).to_contain_text("Ask me to make a listing")
    assert state["draft"]["fields"]["product_name"] == "Destined Rivals Booster Box"
    state["sync"] = {"state": "current", "last_success": "2026-12-01T10:00:00Z"}
    state["matches"] = {"123456": [{"kind": "cancellation", "case_id": "C001", "order_id": "123456",
        "status": "CANCELLATION_REQUEST_COMPLETE", "amount": 5.43, "currency": "USD",
        "updated": None, "synced": state["sync"]["last_success"], "stale": False}]}
    ask("Cancel status for 123456")
    expect(log).to_contain_text("Cancellation C001")
    expect(log).to_contain_text("USD 5.43")
    ask("Which of those are still pending?")
    expect(log).to_contain_text("No pending case")
    ask("Refund issue on order 654321")
    expect(log).to_contain_text("654321 · No matching case")


def release_chat(page, state, key="chat_release"):
    for _ in range(200):
        if key in state:
            return state.pop(key)()
        page.wait_for_timeout(25)
    raise AssertionError("The chat request was never sent.")


def test_agent_workspace_markup_is_limited_to_the_manager_chat():
    for context in ({}, {"employee_assistant": True}):
        html = render_listing(current_user={"role": "employee"}, **context)
        assert 'class="listing-header"' in html
        assert "agent-app" not in html and 'id="chat-new"' not in html and 'id="listing-editor"' not in html
    assert 'id="assistant-form"' not in render_listing(current_user={"role": "manager"})
    agent = render_listing(current_user={"role": "manager"}, employee_assistant=True, manager_chat=True)
    assert 'data-view="agent"' in agent and agent.count('id="assistant-form"') == 1
    assert 'class="listing-header"' not in agent


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
@pytest.mark.parametrize("width", [390, 1280])
def test_agent_chat_first_workspace_keeps_conversation_across_views(ui, width):
    page, state = ui
    page.set_viewport_size({"width": width, "height": 800})
    state["chat_hold"] = True
    state["chat_reply"] = {"answer": "Prepared a **local** draft.", "draft_id": "test", "sources": {
        "Orders": "/tiktok/orders", "Returns in Seller Center": "https://seller-us.tiktok.com/order/return"}}
    page.goto(AGENT)
    agent_link = page.get_by_role("link", name="Agent", exact=True)
    drafts_link = page.get_by_role("link", name="Listing drafts")
    question = page.get_by_label("Message Degen Agent")
    send = page.get_by_role("button", name="Send")
    starters = page.locator("#chat-starters button")

    expect(page.get_by_role("heading", name="Degen Agent", level=1)).to_have_count(1)
    expect(agent_link).to_have_attribute("aria-current", "page")
    expect(page.locator("#listing-editor")).to_be_hidden()
    expect(page.locator("#chat-empty")).to_be_visible()
    expect(starters).to_have_count(3)
    rows = starters.evaluate_all("els => els.map(el => Math.round(el.getBoundingClientRect().top))")
    assert len(set(rows)) == (3 if width < 768 else 1)

    # One scroll area: the page fits the viewport and only the conversation scrolls.
    assert page.locator("#agent-chat").evaluate("el => getComputedStyle(el).overflowY") == "auto"
    assert page.locator("#assistant-log").evaluate("el => getComputedStyle(el).overflowY") == "visible"
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
    assert page.evaluate("document.documentElement.scrollHeight <= window.innerHeight")
    assert page.locator(".chat-column").bounding_box()["width"] <= 760
    assert question.evaluate("el => getComputedStyle(el).fontSize") == "16px"
    box = send.bounding_box()
    assert box["x"] + box["width"] <= width and box["y"] + box["height"] <= 800
    if width < 768:
        assert box["height"] >= 44

    # The empty state leaves as soon as a prompt is submitted, before any answer.
    starters.first.click()
    expect(page.locator("#chat-empty")).to_be_hidden()
    expect(page.locator(".chat-turn.is-pending .chat-question")).to_have_text("You: How did our latest stream do?")
    expect(page.locator("#notice")).to_have_text("Working…")
    expect(send).to_be_disabled()
    release_chat(page, state)

    answer = page.get_by_role("log").locator(".chat-answer")
    expect(answer.locator("strong")).to_have_text("local")
    expect(page.locator(".chat-turn.is-pending")).to_have_count(0)
    expect(page.locator("#chat-empty")).to_be_hidden()
    expect(page.locator("#notice")).to_be_hidden()
    expect(send).to_be_enabled()
    sources = answer.locator(".chat-sources")
    expect(sources.locator("span")).to_have_text("Sources")
    expect(sources.get_by_role("link")).to_have_count(2)
    orders = sources.get_by_role("link", name="Orders", exact=True)
    assert orders.get_attribute("href") == "/tiktok/orders" and orders.get_attribute("target") is None
    external = sources.get_by_role("link", name="Returns in Seller Center")
    assert external.get_attribute("href") == "https://seller-us.tiktok.com/order/return"
    assert external.get_attribute("target") == "_blank"
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")

    # The saved-draft action opens the editor view in place and keeps its deep link.
    question.fill("Unsent follow-up")
    saved = answer.get_by_role("link", name="Open saved draft")
    assert saved.get_attribute("href") == BASE + "?draft=test"
    saved.click()
    expect(page.locator("#workspace")).to_be_visible()
    expect(page.locator("#agent-chat")).to_be_hidden()
    expect(question).to_be_hidden()
    expect(drafts_link).to_have_attribute("aria-current", "page")
    expect(agent_link).not_to_have_attribute("aria-current", "page")
    assert page.url == AGENT + "?draft=test"
    page.locator("#save-draft").click()
    expect(page.locator("#save-draft")).to_be_enabled()
    assert state["draft"]["version"] == 2
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")

    # Switching views keeps the conversation, the unsent text and the open draft.
    agent_link.click()
    expect(page.locator("#listing-editor")).to_be_hidden()
    expect(answer).to_contain_text("Prepared a local draft.")
    expect(question).to_have_value("Unsent follow-up")
    assert page.url == AGENT
    drafts_link.click()
    expect(page.locator("#workspace")).to_be_visible()
    assert page.url == AGENT + "?view=drafts"
    assert len(state["chat_requests"]) == 1


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_failed_turn_restores_message_for_retry_and_new_chat_starts_clean(ui):
    page, state = ui
    state["chat_error"] = RETRY_TEXT
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    notice = page.locator("#notice")
    expect(page.get_by_role("button", name="Send")).to_be_enabled()

    question.fill("Line one")
    question.press("Shift+Enter")
    page.keyboard.type("line two")
    assert not state["chat_requests"]
    question.press("Enter")
    expect(notice).to_have_text(RETRY_TEXT)
    expect(notice).to_have_class(re.compile(r"\bis-error\b"))
    expect(question).to_have_value("Line one\nline two")
    expect(page.locator(".chat-turn")).to_have_count(0)
    expect(page.locator("#chat-empty")).to_be_visible()

    # Resending the restored text reuses the same request, so a completed turn is not repeated.
    state["chat_error"] = ""
    question.press("Enter")
    expect(page.get_by_role("log").locator(".chat-answer")).to_have_text("Degen Agent: Done.")
    expect(question).to_have_value("")
    expect(notice).to_be_hidden()
    first, retry = state["chat_requests"]
    assert first["message"] == "Line one\nline two" and retry == first

    page.get_by_role("button", name="New chat").click()
    expect(page.locator("#chat-empty")).to_be_visible()
    expect(page.locator(".chat-turn")).to_have_count(0)
    question.fill("Fresh question")
    question.press("Enter")
    expect(page.locator(".chat-answer")).to_have_count(1)
    fresh = state["chat_requests"][2]
    assert fresh["conversation"] != first["conversation"] and fresh["version"] == 0

    # The conversation belongs to the browser session and returns after a reload.
    page.reload()
    expect(page.locator(".chat-question")).to_have_text("You: Fresh question")
    expect(page.locator("#chat-empty")).to_be_hidden()


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_pending_answer_locks_only_the_chat_and_saved_chats_come_back(ui):
    page, state = ui
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    send = page.get_by_role("button", name="Send")
    new_chat = page.get_by_role("button", name="New chat")
    expect(send).to_be_enabled()
    expect(page.locator("#chat-recent")).to_be_hidden()

    state["chat_hold"] = True
    question.fill("First question")
    question.press("Enter")
    expect(send).to_be_disabled()
    # Only the chat waits for its answer. The listing editor and New chat stay usable.
    expect(page.locator("#new-draft")).to_be_enabled()
    expect(new_chat).to_be_enabled()
    release_chat(page, state)
    expect(page.locator(".chat-answer")).to_have_count(1)
    expect(send).to_be_enabled()
    state["chat_hold"] = False

    # A fresh chat offers the saved one, and picking it reloads it from the server.
    new_chat.click()
    recent = page.get_by_role("navigation", name="Recent chats")
    expect(recent.get_by_role("button")).to_have_count(1)
    recent.get_by_role("button", name="First question").click()
    expect(page.locator(".chat-question")).to_have_text("You: First question")
    expect(page.locator("#chat-empty")).to_be_hidden()

    # A tab with no chat of its own (like a second tab) resumes the recent chat.
    page.evaluate("sessionStorage.clear()")
    page.reload()
    expect(page.locator(".chat-question")).to_have_text("You: First question")
    question.fill("Follow-up")
    question.press("Enter")
    expect(page.locator(".chat-answer")).to_have_count(2)
    assert state["chat_requests"][-1]["conversation"] == state["chat_requests"][0]["conversation"]
    assert state["chat_requests"][-1]["version"] == 1


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_try_again_resends_the_same_turn_even_when_reloading_the_chat_fails(ui):
    page, state = ui
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    retry = page.locator("#chat-retry")
    expect(page.get_by_role("button", name="Send")).to_be_enabled()
    expect(retry).to_be_hidden()

    state["chat_error"] = RETRY_TEXT
    state["history_error"] = "History is unavailable."
    question.fill("Price on Charizard?")
    question.press("Enter")
    # The answer's error is what shows, even though reloading the chat failed too.
    expect(page.locator("#notice")).to_have_text(RETRY_TEXT)
    expect(question).to_have_value("Price on Charizard?")
    expect(page.locator(".chat-turn")).to_have_count(0)
    expect(page.locator("#chat-empty")).to_be_visible()
    expect(retry).to_be_visible()

    state["chat_error"] = state["history_error"] = ""
    retry.click()
    expect(page.get_by_role("log").locator(".chat-answer")).to_have_text("Degen Agent: Done.")
    expect(retry).to_be_hidden()
    expect(question).to_have_value("")
    first, again = state["chat_requests"]
    assert again == first


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_draft_deep_link_opens_the_editor_view_on_the_same_route(ui):
    page, state = ui
    page.goto(AGENT + "?draft=test")
    expect(page.locator("#workspace")).to_be_visible()
    expect(page.get_by_role("link", name="Listing drafts")).to_have_attribute("aria-current", "page")
    expect(page.locator("#agent-chat")).to_be_hidden()
    expect(page.locator("#assistant-form")).to_be_hidden()
    expect(page.locator("#handoff-link")).to_have_attribute("href", BASE + "?draft=test")
    assert page.url == AGENT + "?draft=test"

    page.get_by_role("button", name="New chat").click()
    expect(page.locator("#chat-empty")).to_be_visible()
    expect(page.locator("#listing-editor")).to_be_hidden()
    assert page.url == AGENT

    page.goto(AGENT + "?view=drafts")
    expect(page.locator("#draft-list button")).to_have_count(1)
    expect(page.locator("#draft-picker")).to_be_visible()
    expect(page.locator("#agent-chat")).to_be_hidden()


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_cannot_send_until_the_saved_chat_has_loaded(ui):
    page, state = ui
    state["history_hold"] = True
    page.goto(AGENT)
    send = page.get_by_role("button", name="Send")
    starter = page.get_by_role("button", name="Which refunds need attention?")
    # review: a question sent while the saved chat was loading could land in a
    # conversation that was then replaced on screen.
    expect(send).to_be_disabled()
    expect(starter).to_be_disabled()
    starter.click(force=True)
    page.get_by_label("Message Degen Agent").press("Enter")
    state["history_hold"] = False
    release_chat(page, state, "history_release")
    expect(send).to_be_enabled()
    assert state["chat_requests"] == []


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_new_chat_during_a_slow_answer_is_usable_right_away(ui):
    page, state = ui
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    send = page.get_by_role("button", name="Send")
    expect(send).to_be_enabled()
    state["chat_hold"] = True
    question.fill("First question")
    question.press("Enter")
    expect(send).to_be_disabled()
    # review: after New chat, Send stayed dead until the abandoned answer finished.
    page.get_by_role("button", name="New chat").click()
    expect(send).to_be_enabled()
    first_release = state.pop("chat_release")
    state["chat_hold"] = False
    question.fill("Second question")
    question.press("Enter")
    expect(page.locator(".chat-answer")).to_have_count(1)
    # The first answer finishing later stays in its own chat.
    first_release()
    page.wait_for_timeout(200)
    expect(page.locator(".chat-question")).to_have_text(["You: Second question"])
    first, second = state["chat_requests"]
    assert first["conversation"] != second["conversation"]


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_slow_saved_chat_does_not_replace_a_new_chat(ui):
    page, state = ui
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    question.fill("First question")
    question.press("Enter")
    expect(page.locator(".chat-answer")).to_have_count(1)
    new_chat = page.get_by_role("button", name="New chat")
    new_chat.click()
    state["history_hold"] = True
    page.get_by_role("navigation", name="Recent chats").get_by_role("button", name="First question").click()
    # New chat must unlock before the old request is released.
    expect(page.get_by_role("button", name="Send")).to_be_disabled()
    new_chat.click()
    expect(page.get_by_role("button", name="Send")).to_be_enabled()
    state["late_error"] = "Old chat failed"
    state["history_hold"] = False
    release_chat(page, state, "history_release")
    expect(page.get_by_role("button", name="Send")).to_be_enabled()
    expect(page.locator(".chat-turn")).to_have_count(0)
    expect(page.locator("#chat-empty")).to_be_visible()


    page.wait_for_timeout(200)
    expect(page.locator("#notice")).to_be_hidden()


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_background_answer_preserves_current_error(ui):
    page, state = ui
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    expect(page.get_by_role("button", name="Send")).to_be_enabled()
    state["chat_hold"] = True
    question.fill("First question")
    question.press("Enter")
    expect(page.get_by_role("button", name="Send")).to_be_disabled()
    page.get_by_role("button", name="New chat").click()
    state["chat_hold"] = False
    state["chat_error"] = RETRY_TEXT
    question.fill("Second question")
    question.press("Enter")
    expect(page.locator("#notice")).to_have_text(RETRY_TEXT)
    release_chat(page, state, "chat_release")
    page.wait_for_timeout(200)
    expect(page.locator("#notice")).to_have_text(RETRY_TEXT)


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_agent_cards_are_text_only_and_drafts_stay_with_their_chat(ui):
    page, state = ui
    state["chat_reply"] = {"answer": "untrusted fallback", "notice": "Check the barcode.",
                           "cards": [{"kind": "inventory", "title": "<b>Charizard</b>", "metric": "$189.99",
                                      "lines": ["Case A", "DGN-000101"], "inventory_id": 42}]}
    page.goto(AGENT)
    send = page.get_by_role("button", name="Send")
    question = page.get_by_label("Message Degen Agent")
    expect(send).to_be_enabled()
    question.fill("First chat")
    question.press("Enter")
    card = page.locator(".agent-result")
    expect(card.locator("h3")).to_have_text("<b>Charizard</b>")
    expect(card.locator("strong")).to_have_text("$189.99")
    expect(card.locator("a")).to_have_attribute("href", "/inventory/42")
    expect(page.locator(".chat-answer")).not_to_contain_text("untrusted fallback")
    assert card.evaluate("el => el.getBoundingClientRect().right <= innerWidth")
    page.get_by_role("button", name="New chat").click()
    question.fill("Keep this local")
    page.get_by_role("button", name="First chat").click()
    expect(card).to_be_visible()
    expect(question).to_have_value("")
    page.get_by_role("button", name="New chat").click()
    page.get_by_role("button", name="Unsent message").click()
    expect(question).to_have_value("Keep this local")
    assert len(state["chat_requests"]) == 1


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
@pytest.mark.parametrize("return_first", [True, False])
def test_agent_failed_background_send_can_be_recovered(ui, return_first):
    page, state = ui
    page.goto(AGENT)
    send = page.get_by_role("button", name="Send")
    question = page.get_by_label("Message Degen Agent")
    expect(send).to_be_enabled()
    question.fill("First chat")
    question.press("Enter")
    expect(page.locator(".chat-answer")).to_have_count(1)
    state["fail_later"] = True
    question.fill("Recover me")
    question.press("Enter")
    expect(send).to_be_disabled()
    page.get_by_role("button", name="New chat").click()
    if return_first:
        page.get_by_role("button", name="First chat").click()
        expect(page.locator(".chat-answer")).to_have_count(1)
        expect(page.locator(".is-pending")).to_contain_text("Recover me")
        state["history_error"] = "History unavailable"
    release_chat(page, state)
    if not return_first:
        expect(page.locator("#notice")).to_be_hidden()
        page.get_by_role("button", name="First chat").click()
    expect(page.locator("#notice")).to_have_text(RETRY_TEXT)
    expect(question).to_have_value("Recover me")
    expect(page.locator(".is-pending")).to_have_count(0)
    state["history_error"] = ""
    state["fail_later"] = False
    page.locator("#chat-retry").click()
    expect(page.locator(".chat-answer")).to_have_count(2)
    assert state["chat_requests"][-1] == state["chat_requests"][-2]


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_background_failure_preserves_newer_message_while_retrying_original(ui):
    page, state = ui
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    send = page.get_by_role("button", name="Send")
    expect(send).to_be_enabled()
    question.fill("Saved chat")
    question.press("Enter")
    expect(page.locator(".chat-answer")).to_have_count(1)
    state["fail_later"] = True
    question.fill("Original request")
    question.press("Enter")
    expect(send).to_be_disabled()
    question.fill("Newer draft")
    page.get_by_role("button", name="New chat").click()
    release_chat(page, state)
    page.get_by_role("button", name="Saved chat", exact=True).click()
    expect(page.locator("#notice")).to_have_text(RETRY_TEXT)
    expect(question).to_have_value("Newer draft")
    state["fail_later"] = False
    expect(page.locator("#chat-retry-row")).to_contain_text("Original request")
    page.locator("#chat-retry").click()
    expect(page.locator(".chat-answer")).to_have_count(2)
    original, retry = state["chat_requests"][-2:]
    assert retry == original
    expect(question).to_have_value("Newer draft")


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_editing_restored_failure_retries_the_edit(ui):
    page, state = ui
    state["chat_error"] = RETRY_TEXT
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    expect(page.get_by_role("button", name="Send")).to_be_enabled()
    question.fill("Original request")
    question.press("Enter")
    expect(page.locator("#notice")).to_have_text(RETRY_TEXT)
    state["chat_error"] = ""
    question.fill("Edited request")
    page.locator("#chat-retry").click()
    expect(page.locator(".chat-answer")).to_have_count(1)
    original, retry = state["chat_requests"]
    assert retry["request_id"] != original["request_id"]
    assert retry["message"] == "Edited request"


@pytest.mark.parametrize("ui", ["agent"], indirect=True)
def test_recovered_committed_request_keeps_newer_text(ui):
    page, state = ui
    state["lost_response"] = True
    page.goto(AGENT)
    question = page.get_by_label("Message Degen Agent")
    send = page.get_by_role("button", name="Send")
    expect(send).to_be_enabled()
    question.fill("First question")
    question.press("Enter")
    expect(send).to_be_disabled()
    question.fill("Still composing")
    release_chat(page, state)
    expect(page.locator(".chat-answer")).to_have_count(1)
    expect(question).to_have_value("Still composing")
    expect(page.locator("#chat-retry-row")).to_be_hidden()
