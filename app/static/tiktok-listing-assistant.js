(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const base = '/tiktok/products/assistant';
  const config = JSON.parse($('listing-config').textContent);
  const csrf = config.csrf;
  let draft = null, categories = [], presets = [], busy = false, dirty = false;
  let priceDirty = false, priceEditVersion = 0;
  const blockedAttempts = new Map();
  const fulfillmentLabels = {sealed: 'Shipped Sealed', rip: 'Live Rip', both: 'Shipped Sealed or Live Rip'};
  function fulfillmentCopy(mode) {
    const sealed = 'Shipped Sealed: You receive the complete product unopened in its original sealed packaging.';
    const rip = 'Live Rip: This product is opened during a Degen Collectibles TikTok livestream. It will not be shipped sealed. Bulk cards: During the stream, our host usually asks whether you would like your bulk cards included.';
    return mode === 'both' ? 'Choose Shipped Sealed or Live Rip when ordering. ' + sealed + ' ' + rip : mode === 'rip' ? rip : sealed;
  }
  function allocationText(f) {
    if ((f.fulfillment_mode || 'sealed') !== 'both') return '';
    const total = Number(f.quantity), sealed = f.sealed_quantity === '' || f.sealed_quantity == null ? Math.ceil(total / 10) : Number(f.sealed_quantity);
    if (f.quantity === '' || !Number.isInteger(total) || total < 0 || total > 999999 || !Number.isInteger(sealed) || sealed < 0 || sealed > total) return 'Enter total stock and a sealed allocation between zero and that total.';
    return `${sealed} Shipped Sealed at $${f.price || '—'} + ${total - sealed} Live Rip at $${f.rip_price || f.price || '—'} = ${total} total. ${total < 2 ? 'Only one option can have stock with fewer than two units.' : ''}`;
  }
  function renderAllocation() {
    const f = fields(), mode = f.fulfillment_mode || 'sealed';
    $('variant-allocation').hidden = mode !== 'both';
    $('allocation-summary').textContent = allocationText(f);
    $('fulfillment-copy').textContent = fulfillmentCopy(mode);
    $('price-scope').textContent = mode === 'both'
      ? 'This is the Shipped Sealed price. Live Rip uses this price unless you set a separate Live Rip price in Edit details.'
      : 'Price per ' + (mode === 'rip' ? 'Live Rip' : 'Shipped Sealed') + ' unit.';
  }
  function marketPrice() {
    const market = draft?.defaults?.sources?.price;
    const product = draft?.selected_product;
    const amount = Number(market?.amount);
    return market?.label === 'TCGPlayer Market via TCGTracking'
      && market.language === fields().language && market.product_name === fields().product_name
      && product?.external_id && market.url === 'https://www.tcgplayer.com/product/' + product.external_id
      && Number.isFinite(amount) && amount > 0 && amount <= 999999.99
      ? { ...market, cents: Math.round(amount * 100) } : null;
  }
  function adjustedPrice(market, percent) {
    return (Math.round(market.cents * (100 + percent) / 100) / 100).toFixed(2);
  }
  function renderPrice() {
    const market = marketPrice(), f = fields();
    const selected = ['0', '5', '10'].includes(f.price_mode) && market
      && Number(f.price) === Number(adjustedPrice(market, Number(f.price_mode))) ? f.price_mode : 'custom';
    const reference = $('market-reference'); reference.replaceChildren();
    if (market) {
      const checked = new Date(market.looked_up_at);
      reference.textContent = `Market reference: $${(market.cents / 100).toFixed(2)} · ${market.language}`
        + (market.looked_up_at && Number.isFinite(checked.getTime()) ? ' · looked up ' + checked.toLocaleString() : '') + '. ';
      const link = document.createElement('a'); link.href = market.url; link.target = '_blank'; link.rel = 'noopener noreferrer'; link.textContent = 'TCGPlayer'; reference.append(link);
    } else reference.textContent = 'No verified market price for this product and edition. Percentage adjustments are unavailable; enter a price manually.';
    document.querySelectorAll('[data-price-adjustment]').forEach(button => {
      const amount = market && Number(adjustedPrice(market, Number(button.dataset.priceAdjustment)));
      button.disabled = busy || draft?.status !== 'draft' || draft?.image_job?.status === 'running' || !amount || amount > 999999.99;
      button.setAttribute('aria-pressed', String(selected === button.dataset.priceAdjustment));
    });
    $('price-state').textContent = selected !== 'custom'
      ? (selected === '0' ? 'Market price · 0% adjustment.' : 'Market price + ' + selected + '%.')
      : !f.price ? 'Enter a custom price' + (market ? ' or choose a market adjustment.' : '.')
      : 'Custom price · kept as entered.' + (market ? ' Choose a percentage to replace it with the current market reference.' : '');
  }
  // The chat and the listing editor share one notice. Each clears only its own
  // message, so a background editor load can't wipe out a chat error.
  let noticeOwner = '';
  function notice(text, failed, owner = 'editor') {
    $('notice').textContent = text; $('notice').hidden = !text; $('notice').classList.toggle('is-error', Boolean(failed));
    noticeOwner = text ? owner : '';
  }
  function clearNotice(owner) { if (noticeOwner === owner) notice(''); }
  async function api(path, body, method) {
    const upload = body instanceof FormData;
    const response = await fetch(base + path, {method: method || (body ? 'POST' : 'GET'),
      headers: {'X-CSRF-Token': csrf, ...(!upload && body ? {'Content-Type': 'application/json'} : {})},
      body: body ? (upload ? body : JSON.stringify(body)) : undefined});
    if (!response.headers.get('content-type')?.includes('json') && !response.ok) {
      throw new Error('The request did not finish. Reload the conversation or try again.');
    }
    const result = await response.json();
    if (!response.ok) {
      const error = new Error(typeof result.detail === 'string' ? result.detail : result.detail?.message || 'Unable to complete this step. Check the fields and try again.');
      error.code = result.detail?.code;
      throw error;
    }
    return result;
  }
  // Chat controls (data-chat) belong to the chat's own request, so a listing step
  // never locks the chat and a pending answer never locks the listing editor.
  const editorButtons = () => document.querySelectorAll('button:not([data-chat])');
  async function task(fn) {
    if (busy) return;
    busy = true; $('image-recovery').hidden = true;
    if (!(noticeOwner === 'chat' && $('notice').classList.contains('is-error'))) notice('Working…');
    lockState();
    editorButtons().forEach(b => b.disabled = true);
    try { await fn(); clearNotice('editor'); }
    catch (error) { notice(error.message, true); }
    finally { busy = false; editorButtons().forEach(b => b.disabled = false); lockState(); }
  }
  // Each conversation can have one answer on the way. "New chat" stays usable
  // while it is, so a slow answer never leaves the page stuck. While a saved
  // chat is loading, nothing can be sent into the wrong conversation.
  const pendingChats = new Map();
  const chatInputs = new Map(), failedSends = new Map();
  function showRetry(failure) {
    const row = $('chat-retry-row');
    row.hidden = false;
    $('chat-retry').textContent = failure.separateDraft ? 'Retry failed message' : 'Try again';
    let original = row.querySelector('span');
    if (!original) {
      original = document.createElement('span');
      row.prepend(original);
    }
    original.textContent = failure.separateDraft ? 'Failed: ' + failure.turn.message + ' ' : '';
  }
  function restoreFailure() {
    const failure = failedSends.get(conversation);
    if (!failure) return;
    retryTurn = failure.turn.version === chatVersion ? failure.turn : null;
    showRetry(failure);
    notice(failure.error, true, 'chat');
  }
  let chatLoading = false, activeChatTask = 0;
  const chatBusy = () => chatLoading || pendingChats.has(conversation);
  function syncChatControls() {
    const busyNow = chatBusy();
    document.querySelectorAll('#assistant-form [data-chat], #chat-starters [data-chat], #chat-retry')
      .forEach(b => b.disabled = busyNow);
    document.querySelectorAll('#chat-recent-list [data-chat]').forEach(b => b.disabled = chatLoading);
  }
  async function chatTask(fn, {load = false} = {}) {
    if (load ? chatLoading : chatBusy()) return;
    const taskId = ++activeChatTask;
    const asked = conversation;
    if (load) chatLoading = true; else pendingChats.set(asked, null);
    syncChatControls(); notice('Working…', false, 'chat');
    try {
      await fn();
      if (taskId === activeChatTask) {
        clearNotice('chat');
        restoreFailure();
      }
    } catch (error) {
      if (load ? taskId === activeChatTask : asked === conversation) notice(error.message, true, 'chat');
    } finally {
      if (!load) pendingChats.delete(asked);
      else if (taskId === activeChatTask) chatLoading = false;
      syncChatControls();
    }
  }
  const path = suffix => '/drafts/' + draft.id + suffix;
  function fields() {
    const result = {};
    document.querySelectorAll('[data-field]').forEach(e => result[e.dataset.field] = e.type === 'checkbox' ? e.checked : e.value);
    result.attributes = {...(draft?.fields.attributes || {})};
    document.querySelectorAll('[data-attribute]').forEach(e => result.attributes[e.dataset.attribute] = e.value);
    return result;
  }
  function option(select, value, label) {const el = document.createElement('option'); el.value = value; el.textContent = label; select.append(el);}
  function showGamePicker() { $('other-game-picker').hidden = $('search-game').value !== 'other'; }
  function restoreGame(game) {
    const id = typeof game === 'object' ? game?.id : game;
    const name = typeof game === 'object' ? game?.name : game;
    const known = Array.from($('search-game').options).find(o => o.value !== 'other' && o.value.toLowerCase() === String(id || '').toLowerCase());
    $('catalog-game').replaceChildren(); option($('catalog-game'), '', 'Search and choose a game');
    $('game-query').value = '';
    $('game-search-status').textContent = 'Search the catalog, choose the exact game, then find your product above.';
    if (known) $('search-game').value = known.value;
    else if (id || name) {
      $('search-game').value = 'other'; $('game-query').value = name || '';
      if (String(id).startsWith('catalog:')) {option($('catalog-game'), id, name); $('catalog-game').value = id;}
    } else $('search-game').value = 'Pokemon';
    showGamePicker();
  }
  async function findGames() {
    const query = $('game-query').value.trim();
    if (!query) throw new Error('Enter the game name to search for.');
    const result = await api('/games?q=' + encodeURIComponent(query));
    $('catalog-game').replaceChildren(); option($('catalog-game'), '', 'Choose the exact game');
    result.games.forEach(g => option($('catalog-game'), g.id, g.name));
    if (result.games.length === 1) $('catalog-game').value = result.games[0].id;
    $('game-search-status').textContent = [result.warning, result.games.length
      ? result.games.length + ' matching game' + (result.games.length === 1 ? '' : 's') + '. Choose the exact game, then find your product.'
      : 'No matching game found. Try a different name or upload your product image and enter details manually.'].filter(Boolean).join(' ');
  }
  function setField(key, value) {
    const el = document.querySelector(`[data-field="${key}"]`);
    if (!el) return;
    if (el.type === 'checkbox') el.checked = value === true;
    else {if (el.tagName === 'SELECT' && value && !Array.from(el.options).some(o => o.value === value)) option(el, value, value); el.value = value || '';}
  }
  function setImage(id, src) {$(id).hidden = !src; if (src) $(id).src = src; else $(id).removeAttribute('src');}
  function hydrate(d) {
    const changedDraft = draft?.id !== d.id;
    const changedIdentification = JSON.stringify(draft?.identification) !== JSON.stringify(d.identification);
    // A late defaults/preview response must not discard an unsaved price edit.
    const sameProduct = draft?.id === d.id && draft.fields.product_name === d.fields.product_name
      && draft.fields.language === d.fields.language && draft.selected_product?.external_id === d.selected_product?.external_id;
    const pendingPrice = sameProduct && priceDirty ? fields() : null;
    if (draft?.id !== d.id) {$('stock-counts').textContent = ''; $('image-change').value = '';}
    if (!sameProduct) priceDirty = false;
    draft = d;
    if ($('handoff-link')) $('handoff-link').href = base + '?draft=' + encodeURIComponent(d.id);
    dirty = false;
    document.querySelectorAll('[data-field]').forEach(e => setField(e.dataset.field, d.fields[e.dataset.field]));
    setField('duplicates_confirmed', false);
    if (pendingPrice) {setField('price', pendingPrice.price); setField('price_mode', pendingPrice.price_mode); setField('review_confirmed', false); dirty = true;}
    if (!d.fields.fulfillment_mode) setField('fulfillment_mode', 'sealed');
    $('draft-picker').hidden = true; $('workspace').hidden = false;
    $('save-status').textContent = pendingPrice ? 'Unsaved price change' : 'Saved · ' + new Date(d.updated_at).toLocaleTimeString();
    setImage('photo-preview', d.assets.photo); setImage('source-preview', d.assets.source); setImage('designed-preview', d.assets.designed);
    const i = d.identification;
    $('identification').textContent = i ? [i.name, i.language, 'Confidence: ' + i.confidence, ...i.uncertainties].filter(Boolean).join(' · ') : 'Confirm the edition, language and product type before continuing.';
    if (changedDraft || changedIdentification) {
      $('search-query').value = (changedIdentification && i ? i.search_query || i.name : d.search_query || i?.search_query || i?.name) || '';
      restoreGame(changedIdentification && i ? (i.game || 'other') : d.search_game || d.selected_product?.game || i?.game);
      if (i && !i.game && !d.search_game) {$('search-game').value = 'other'; $('game-query').value = ''; showGamePicker();}
    }
    const s = d.selected_product;
    $('source-info').textContent = s ? [s.name, s.source_name].filter(Boolean).join(' · ') : 'No product image selected.';
    if (d.shop_metadata) applyShopFields(d.shop_metadata);
    $('product-languages').replaceChildren();
    (d.language_options || []).forEach(value => option($('product-languages'), value, value));
    setImage('summary-image', d.assets.source);
    $('summary-product').textContent = d.fields.product_name || 'Your product';
    const source = d.defaults?.sources?.shop;
    if (source?.brand_name) {
      const brandOption = Array.from($('brand').options).find(o => o.value === d.fields.brand_id);
      if (brandOption) brandOption.textContent = source.brand_name;
    }
    $('defaults-summary').textContent = [fulfillmentLabels[d.fields.fulfillment_mode || 'sealed'], d.fields.language,
      source ? 'Shop settings from ' + source.title : 'Shop settings need review'].filter(Boolean).join(' · ');
    $('defaults-warning').textContent = [d.defaults?.warning, d.missing_defaults?.length ? 'Needed: ' + d.missing_defaults.join(', ') + '.' : ''].filter(Boolean).join(' ');
    $('image-history').replaceChildren();
    (d.image_history || []).forEach(entry => {
      const button = document.createElement('button'); button.type='button'; button.className='candidate';
      const img = document.createElement('img'); img.src=d.assets[entry.key]; img.alt='Previous listing image';
      const label = document.createElement('span'); label.textContent='Use this version'; button.append(img,label);
      button.onclick=()=>task(async()=>{hydrate(await api(path('/restore-image'), {version:draft.version,key:entry.key}));});
      $('image-history').append(button);
    });
    $('previous-images').hidden = !(d.image_history || []).length;
    renderCandidates(); renderReview(); renderAllocation(); lockState();
  }
  function lockState() {
    if (!draft) return;
    const locked = draft.status !== 'draft';
    const generating = draft.image_job?.status === 'running';
    document.querySelectorAll('[data-panel] input,[data-panel] select,[data-panel] textarea,[data-panel] button').forEach(e => e.disabled = locked || generating || busy);
    $('save-draft').disabled = locked || generating || busy;
    renderPrice();
    $('submission-result').hidden = !locked;
    $('stock-transfer').hidden = !config.stockTransfersEnabled || draft.status !== 'submitted' || draft.fields.fulfillment_mode !== 'both';
    const transfer = draft.stock_transfer;
    $('confirm-transfer').hidden = transfer?.status !== 'preview';
    $('confirm-transfer').disabled = busy;
    $('reconcile-transfer').hidden = !['needs_review','in_progress'].includes(transfer?.status);
    $('reconcile-transfer').disabled = busy;
    $('refresh-stock').disabled = busy;
    $('preview-transfer').disabled = busy || ['in_progress','needs_review'].includes(transfer?.status);
    $('transfer-amount').disabled = busy;
    $('transfer-summary').textContent = transfer ? (transfer.status === 'preview' ? `Move ${transfer.amount} units: sealed ${transfer.before.sealed} → ${transfer.after.sealed}; Live Rip ${transfer.before.rip} → ${transfer.after.rip}. Total ${transfer.before.sealed + transfer.before.rip} unchanged. Preview expires after 2 minutes.` : transfer.message || 'Transfer in progress. Do not retry.') : '';
    if (locked) {
      $('result-title').textContent = draft.status === 'submitted' ? 'Sent to TikTok' : 'Check submission status';
      $('result-text').textContent = draft.status === 'submitted' ? `Product ${draft.product_id}. Status: ${draft.tiktok_status || 'awaiting read-back'}. Review: ${draft.audit_status || 'not yet reported'}. Verification: ${draft.verification || 'pending'}.` : (draft.submission_error || 'A submission is in progress. Reload before taking another action.');
      if (draft.verification_issues?.length) $('result-text').textContent += ' Check: ' + draft.verification_issues.join(', ') + '.';
      $('verify-submission').hidden = !draft.product_id;
      $('reconcile-panel').hidden = Boolean(draft.product_id);
    }
  }
  async function save() {
    const editVersion = priceEditVersion;
    const d = await api(path('/save'), {version: draft.version, fields: fields()});
    if (editVersion === priceEditVersion) priceDirty = false;
    hydrate(d); return d;
  }
  function step(number) {
    document.querySelectorAll('[data-panel]').forEach(el => el.hidden = Number(el.dataset.panel) !== number);
    document.querySelectorAll('[data-step]').forEach(el => {if (Number(el.dataset.step) === number) el.setAttribute('aria-current', 'step'); else el.removeAttribute('aria-current');});
    if (number === 3) renderReview();
  }
  async function list() {
    const result = await api('/drafts'); $('draft-list').replaceChildren();
    result.drafts.forEach(d => {
      const b = document.createElement('button');
      b.disabled = busy;
      const title = document.createElement('strong'); title.textContent = d.title; const status = document.createElement('span'); status.textContent = d.status; b.append(title, status); b.onclick = () => task(async () => {hydrate(await api('/drafts/' + d.id)); step(d.status !== 'draft' || draft.assets.designed ? 3 : draft.assets.source ? 2 : 1); if (draft.image_job?.status === 'running') {await waitForDesign(); step(3);}}); $('draft-list').append(b);});
  }
  function renderCandidates() {
    $('candidates').replaceChildren();
    (draft.candidates || []).forEach((p, index) => {const b = document.createElement('button'); b.className = 'candidate';
      const url = new URL(p.image_url || 'https://invalid.example');
      if (url.protocol === 'https:' && ['product-images.tcgplayer.com','tcgplayer-cdn.tcgplayer.com','cdn.tcgtracking.com'].includes(url.hostname)) {const img = document.createElement('img'); img.src = url.href; img.alt = p.name; img.referrerPolicy = 'no-referrer'; b.append(img);}
      const text = document.createElement('span'); text.textContent = [p.name, p.language, p.market_price_source === 'TCGPlayer Market' && p.market_price ? '$' + p.market_price + ' market' : ''].filter(Boolean).join(' · '); b.append(text);
      b.onclick = () => task(async () => {hydrate(await api(path('/select'), {version: draft.version, index})); step(2); notice('Looking up product facts and matching your shop settings…'); await loadDefaults();}); $('candidates').append(b);
    });
    if (!(draft.candidates || []).length && Object.hasOwn(draft, 'search_warning')) {const p = document.createElement('p'); p.textContent = 'No matching catalog products found. Try a different name or upload a clean product image.'; $('candidates').append(p);}
    if (draft.search_warning) {const p = document.createElement('p'); p.textContent = draft.search_warning; $('candidates').append(p);}
  }
  function renderReview() {
    const f = draft.fields;
    $('fulfillment-badge').textContent = fulfillmentLabels[f.fulfillment_mode || 'sealed'];
    $('review-fulfillment').textContent = fulfillmentCopy(f.fulfillment_mode || 'sealed');
    $('review-allocation').textContent = allocationText(f);
    $('review-title').textContent = f.title || 'Add a title'; $('review-description').textContent = f.description || '';
    $('review-source').textContent = 'Image source: ' + (draft.selected_product?.source_name || 'not selected');
    const sourceURL = draft.selected_product?.external_url;
    if (sourceURL && sourceURL.startsWith('https://')) {const a = document.createElement('a'); a.href=sourceURL; a.target='_blank'; a.rel='noopener noreferrer'; a.textContent=' · View original product'; $('review-source').append(a);}
    $('review-details').replaceChildren();
    for (const [k,v] of Object.entries({'Price': f.price ? '$' + f.price : 'Missing', 'Quantity': f.quantity || 'Missing', 'Packed weight': (f.weight || '—') + ' lb', 'Packed size': [f.length,f.width,f.height].map(x => x || '—').join(' × ') + ' in', 'Language / edition': f.language || 'Not supplied', 'Category': $('category').selectedOptions[0]?.textContent || f.category_id || 'Missing', 'Warehouse': $('warehouse').selectedOptions[0]?.textContent || f.warehouse_id || 'Missing'})) {const dt = document.createElement('dt'), dd = document.createElement('dd'); dt.textContent = k; dd.textContent = v; $('review-details').append(dt,dd);}
    $('duplicates').hidden = !(draft.duplicates || []).length; $('duplicate-list').replaceChildren();
    (draft.duplicates || []).forEach(d => {const li = document.createElement('li'); li.textContent = `${d.title} (${d.status || 'unknown'}) · ${d.id}`; $('duplicate-list').append(li);});
  }
  function filterCategories() {const current = draft.fields.category_id || ''; const q = $('category-filter').value.toLowerCase(); $('category').replaceChildren(); option($('category'), '', 'Choose category'); categories.filter(c => c.name.toLowerCase().includes(q) || String(c.id) === current).forEach(c => option($('category'), String(c.id), c.name)); setField('category_id', current);}
  function applyShopFields(result) {
    draft.fields.attributes ||= {};
    result.attributes.forEach(a => {if (['language','card language'].includes(String(a.name).toLowerCase())) draft.fields.attributes[a.id] = draft.fields.language || '';});
    categories = result.categories; filterCategories();
    $('warehouse').replaceChildren(); option($('warehouse'), '', 'Choose warehouse'); result.warehouses.forEach(w => option($('warehouse'), String(w.id), w.name)); setField('warehouse_id', draft.fields.warehouse_id);
    $('category-attributes').replaceChildren();
    result.attributes.filter(a => !['language','card language'].includes(String(a.name).toLowerCase())).forEach(a => {const label = document.createElement('label'); label.textContent = a.name + (a.is_required || a.requirement?.is_required ? ' *' : ''); const input = document.createElement('input'); input.dataset.attribute = a.id; input.value = draft.fields.attributes?.[a.id] || ''; input.maxLength = 200; if (a.values?.length) {const list = document.createElement('datalist'); list.id = 'attr-' + a.id; a.values.forEach(v => {const opt = document.createElement('option'); opt.value = v.name; list.append(opt);}); input.setAttribute('list', list.id); label.append(list);} label.append(input); $('category-attributes').append(label);});
    $('shop-warning').textContent = 'Shop settings loaded. You can edit the suggested values here.';
  }
  async function shopFields() {
    hydrate(await api(path('/shop-fields'), {version: draft.version}));
  }
  async function loadDefaults() {
    hydrate(await api(path('/autofill'), {version: draft.version}));
    $('edit-details').open = (draft.missing_defaults || []).some(x => !['Quantity', 'Price'].includes(x));
  }
  async function upload(input, suffix) {
    if (!input.files[0]) return;
    await save();
    const body = new FormData(); body.append('file', input.files[0]); body.append('version', draft.version);
    if (suffix === '/photo') $('search-query').value = '';
    try {hydrate(await api(path(suffix), body));}
    catch(error) {hydrate(await api(path(''))); throw error;}
    finally {input.value = '';}
  }
  $('new-draft').onclick = () => task(async () => {hydrate(await api('/drafts', {})); $('search-query').value = ''; step(1);});
  $('all-drafts').onclick = () => task(async () => {if (draft.status === 'draft') await save(); await list(); $('workspace').hidden = true; $('draft-picker').hidden = false;});
  $('save-draft').onclick = () => task(save);
  $('photo').onchange = () => task(() => upload($('photo'), '/photo'));
  $('source').onchange = () => task(() => upload($('source'), '/source'));
  $('search-game').onchange = showGamePicker;
  $('find-games').onclick = () => task(findGames);
  $('game-query').oninput = () => { $('catalog-game').value = ''; };
  $('game-query').onkeydown = e => {if (e.key === 'Enter') {e.preventDefault(); task(findGames);}};
  $('search-products').onclick = () => task(async () => {
    const game = $('search-game').value === 'other' ? $('catalog-game').value : $('search-game').value;
    if (!game) throw new Error('Search for a game and choose its catalog before finding a product. You can also upload a product image and enter details manually.');
    const query = $('search-query').value;
    await save(); hydrate(await api(path('/search'), {version: draft.version, query, game}));
  });
  $('to-details').onclick = () => task(async () => {await save(); if (!draft.assets.source) throw new Error('Choose a product image first.'); step(2); $('edit-details').open = !draft.defaults;});
  $('refresh-defaults').onclick = () => task(async () => {await save(); await loadDefaults();});
  async function waitForDesign() {
    while (draft.image_job?.status === 'running') {
      notice('Generating with GPT Image 2… Your job is saved. You can reopen this draft to check its progress.');
      await new Promise(resolve => setTimeout(resolve, 2000));
      hydrate(await api(path('')));
    }
    if (draft.image_job?.status === 'failed') {
      const error = new Error(draft.image_job.message);
      error.code = draft.image_job.code;
      throw error;
    }
  }
  function generatePreview(revision = '') { return task(async () => {
    await save();
    if (!revision) {
      const f = draft.fields;
      const missing = ['product_name','language','title','description','price','quantity','category_id','warehouse_id','weight','length','width','height'].filter(k => f[k] == null || f[k] === '');
      (draft.shop_metadata?.attributes || []).forEach(a => {if ((a.is_required || a.requirement?.is_required) && !f.attributes?.[a.id]) missing.push(a.name);});
      if (missing.length) {$('edit-details').open = true; step(2); throw new Error('Complete these details before generating: ' + missing.join(', ') + '.');}
      if (!Number.isInteger(Number(f.quantity)) || Number(f.quantity) < 0) throw new Error('Enter a whole-number quantity of zero or more.');
    }
    notice('Generating with GPT Image 2… This can take several minutes if the provider needs one retry.');
    try {
      hydrate(await api(path('/design'), {version: draft.version, revision}));
      await waitForDesign();
      blockedAttempts.delete(draft.id); step(3);
    } catch (error) {
      if (error.code === 'image_blocked') {
        const count = (blockedAttempts.get(draft.id) || 0) + 1;
        blockedAttempts.set(draft.id, count);
        $('image-recovery').hidden = false;
        $('retry-image').hidden = count > 1;
        if (count > 1) error.message += ' It was blocked again. Change the source image or review the product details before generating again.';
      }
      throw error;
    }
  }); }
  $('generate-preview').onclick = () => generatePreview();
  $('regenerate-image').onclick = () => {const revision = $('image-change').value.trim(); if (!revision) {notice('Describe the changes you want first.'); return;} generatePreview(revision);};
  $('use-source-image').onclick = () => task(async () => {await save(); hydrate(await api(path('/use-source-image'), {version:draft.version})); step(3);});
  $('fulfillment-mode').onchange = () => task(async () => {
    const f = fields();
    const title = f.title.replace(/\s*[—–-]\s*(?:Shipped Sealed or Live Rip|Shipped Sealed|Live Rip(?: Only)?)\s*$/i, '');
    setField('title', (title || f.product_name) + ' — ' + fulfillmentLabels[f.fulfillment_mode]);
    // Migrate only the exact boilerplate created by the old assistant.
    if (f.description === 'One ' + f.product_name + '. Supplied unopened.') setField('description', 'One ' + f.product_name + '.');
    setField('review_confirmed', false); dirty = true; renderAllocation();
    await save();
    if (draft.selected_product?.external_id) await loadDefaults();
  });
  document.querySelector('[data-field="language"]').onchange = () => task(async () => {
    const chosen = fields().language;
    if (chosen === draft.fields.language) return;
    await save();
    $('edit-details').open = true;
    throw new Error('Edition changed. Enter its price and upload a matching product photo using Product → upload a clean image. Review the shipping settings for this edition.');
  });
  $('reset-allocation').onclick = () => { setField('sealed_quantity', ''); setField('review_confirmed', false); dirty = true; renderAllocation(); };
  $('retry-image').onclick = () => generatePreview(draft.image_job?.revision || '');
  $('change-image').onclick = () => { $('image-recovery').hidden = true; notice('Review the product image and details before generating again.'); step(1); };
  $('load-shop').onclick = () => task(async () => {await save(); await shopFields();});
  $('find-brand').onclick = () => task(async () => {const result = await api('/brands?q=' + encodeURIComponent($('brand-query').value) + '&category_id=' + encodeURIComponent($('category').value)); $('brand').replaceChildren(); option($('brand'), '', 'No brand selected'); result.brands.forEach(b => option($('brand'), b.id, b.name)); if (!result.brands.length) throw new Error('No matching brand returned by TikTok. Try another name.');});
  $('category-filter').oninput = filterCategories;
  $('category').onchange = () => task(async () => {await save(); await shopFields();});
  document.querySelectorAll('[data-step],[data-back]').forEach(b => b.onclick = () => task(async () => {if (draft.status === 'draft') await save(); step(Number(b.dataset.step || b.dataset.back));}));
  async function submit(mode) {
    const review = fields();
    const reviewed = review.review_confirmed;
    const reviewedIds = review.duplicates_confirmed ? (draft.duplicates || []).map(match => match.id).sort() : [];
    ['product_confirmed','image_confirmed','shipping_confirmed'].forEach(k => setField(k,reviewed));
    await save();
    if (!draft.fields.review_confirmed) throw new Error('Review the preview and check its confirmation before submitting.');
    try {hydrate(await api(path('/submit'), {version: draft.version, mode, reviewed_duplicate_ids: reviewedIds}));}
    catch(error) {hydrate(await api(path(''))); throw error;}
  }
  $('submit-listing').onclick = () => task(() => submit('LISTING'));
  $('tiktok-draft').onclick = () => task(() => submit('AS_DRAFT'));
  $('verify-submission').onclick = () => task(async () => hydrate(await api(path('/verify'), {})));
  $('refresh-stock').onclick = () => task(async () => {const result = await api(path('/stock')); $('stock-counts').textContent = `Available: ${result.stock.variants.sealed.quantity} sealed / ${result.stock.variants.rip.quantity} Live Rip.`;});
  $('preview-transfer').onclick = () => task(async () => {hydrate(await api(path('/stock/preview'), {version:draft.version, amount:Number($('transfer-amount').value)}));});
  $('confirm-transfer').onclick = () => task(async () => {
    try {hydrate(await api(path('/stock/confirm'), {version:draft.version, transfer_id:draft.stock_transfer.id}));}
    catch(error) {hydrate(await api(path(''))); throw error;}
  });
  $('reconcile-transfer').onclick = () => task(async () => {hydrate(await api(path('/stock/reconcile'), {}));});
  $('reconcile-submission').onclick = () => task(async () => hydrate(await api(path('/reconcile'), {product_id: $('reconcile-id').value})));
  async function loadPresets() {presets = (await api('/packaging')).presets; $('packaging-preset').replaceChildren(); option($('packaging-preset'), '', 'Enter measurements'); presets.forEach((p,i) => option($('packaging-preset'), String(i), p.name));}
  $('packaging-preset').onchange = () => {const p = presets[Number($('packaging-preset').value)]; if ($('packaging-preset').value !== '' && p) {['weight','length','width','height'].forEach(k => setField(k,p[k])); setField('shipping_confirmed',false);dirty=true;}};
  $('save-preset').onclick = () => task(async () => {const f = fields(); await api('/packaging', {name:$('preset-name').value, ...Object.fromEntries(['weight','length','width','height'].map(k => [k,f[k]]))}); await loadPresets(); $('preset-name').value = '';});
  document.querySelectorAll('[data-price-adjustment]').forEach(button => button.onclick = () => {
    const market = marketPrice(); if (!market || button.disabled) return;
    setField('price', adjustedPrice(market, Number(button.dataset.priceAdjustment)));
    setField('price_mode', button.dataset.priceAdjustment);
    setField('review_confirmed', false); dirty = true; priceDirty = true; priceEditVersion++;
    renderPrice(); renderAllocation();
  });
  document.addEventListener('input', e => {if (e.target.matches('[data-field],[data-attribute]')) {
    dirty=true;
    if (e.target.dataset.field === 'price') {setField('price_mode', 'custom'); setField('review_confirmed', false); priceDirty = true; priceEditVersion++;}
    renderAllocation(); renderPrice();
  }});
  window.addEventListener('beforeunload', e => {if (draft?.status === 'draft' && dirty) {e.preventDefault(); e.returnValue = '';}});
  const assistantForm = $('assistant-form');
  let refundIds = [], refundContext = false, waitingForIds = false, pendingRequested = false, listingQuery = '';
  let candidatePrompt = null;
  function say(text, draftId) {
    const line = document.createElement('p');
    line.textContent = text;
    if (draftId) {
      const link = document.createElement('a');
      link.href = base + '?draft=' + encodeURIComponent(draftId);
      link.textContent = 'Open saved draft';
      line.append(' · ', link);
    }
    const log = $('assistant-log');
    log.append(line);
    log.scrollTop = log.scrollHeight;
    return line;
  }
  async function showRefunds(ids, pendingOnly) {
    const {matches, sync} = await api('/refund-status', {ids});
    const lastSuccess = sync.last_success ? new Date(sync.last_success).toLocaleString() : 'unverified';
    say('Refund and cancellation sync: ' + sync.state + '. Last successful check: ' + lastSuccess +
      (sync.state === 'current' ? '.' : '. Results may be incomplete. Verify in Seller Center.'));
    refundIds = ids;
    refundContext = true;
    waitingForIds = false;
    for (const id of ids) {
      let shown = 0;
      const cases = matches[id] || [];
      if (!cases.length) say(id + ' · No matching case in the local sync. Check Seller Center.');
      for (const item of cases) {
        const pending = /PENDING|AWAIT|WAITING|IN_PROGRESS|PROCESSING/i.test(item.status);
        const terminal = /(?:^|_)(COMPLETE|COMPLETED|CLOSED|CANCEL|CANCELLED|CANCELED|REJECTED)$/.test(item.status);
        if (pendingOnly && terminal && !pending && !item.stale) continue;
        shown++;
        const amount = item.amount == null ? 'Amount unavailable' : item.currency + ' ' + item.amount.toFixed(2);
        const updated = item.updated ? new Date(item.updated).toLocaleString() : 'unknown';
        say('Order ' + (item.order_id || 'unknown') + (item.kind === 'cancellation' ? ' · Cancellation ' : ' · Return ') + item.case_id + ' · ' +
          (item.status || 'Status unavailable').replaceAll('_', ' ') + ' · ' +
          (item.request_type ? item.request_type.replaceAll('_', ' ') + ' · ' : '') + amount + ' · Updated ' + updated +
          ' · Synced ' + new Date(item.synced).toLocaleString() +
          (item.outside_lookback ? ' · Last update outside the sync lookback window.' : '') +
          (pendingOnly && !pending && !terminal ? ' · Pending status unconfirmed.' : ''));
      }
      if (pendingOnly && cases.length && !shown) say(id + ' · No pending case among the recorded results.');
    }
  }
  async function findListing(query, game) {
    const names = Array.from($('search-game').options, option => option.value);
    const normalize = value => value.toLowerCase().replaceAll('é', 'e');
    let gameId = names.find(name => name !== 'other' && normalize(name) === normalize(game));
    if (!gameId) {
      const result = await api('/games?q=' + encodeURIComponent(game));
      gameId = result.games.find(entry => normalize(entry.name) === normalize(game))?.id;
      if (!gameId) {
        say(result.warning || 'Choose an exact game name: ' +
          (result.games.slice(0, 6).map(entry => entry.name).join(', ') || names.filter(name => name !== 'other').join(', ')));
        return;
      }
    }
    if (dirty && draft?.status === 'draft') await save();
    hydrate(await api('/drafts', {}));
    $('search-query').value = query;
    step(1);
    say('Searching for ' + query + ' in ' + game + '.', draft.id);
    hydrate(await api(path('/search'), {version: draft.version, query, game: gameId}));
    listingQuery = '';
    const choices = draft.candidates || [];
    if (!choices.length) { say(draft.search_warning || 'No match. Refine the catalog search in the draft.', draft.id); return; }
    candidatePrompt = {id: draft.id, version: draft.version};
    say('Choose the exact edition below or reply with its number or variant. ' +
      choices.map((c, i) => (i + 1) + '. ' + c.name + (c.language ? ' (' + c.language + ')' : '')).join(' · '));
  }
  async function answer(message) {
    const listing = message.match(/^(?:(?:can|could|would) you\s+)?(?:please\s+)?(?:(?:make|create|prepare|draft|build)\s+(?:me\s+)?(?:a\s+|an\s+)?(?:new\s+)?(?:tiktok\s+)?listing(?:\s+draft)?(?:\s+for)?|list)\s+(.+)$/i);
    const followup = /^(?:which (?:of (?:those|these|them) )?(?:are|were)(?: still)? pending|(?:show|list) (?:the )?pending ones|what(?:'s| is) (?:their status|the status of (?:those|these)))\s*[?.!]?$/i.test(message);
    const refundQuestion = /\b(?:refunds?|returns?|cancellations?|orders?)\b/i.test(message);
    if (listing && !followup && !(/^(?:(?:can|could|would) you\s+)?(?:please\s+)?list\s/i.test(message) && refundQuestion)) {
      if (listing[1].length > 180) { say('Use a product name of up to 180 characters.'); return; }
      candidatePrompt = null;
      listingQuery = listing[1].trim().replace(/[?]$/, '');
      refundContext = false;
      waitingForIds = false;
      const games = Array.from($('search-game').options, option => option.value).filter(value => value !== 'other');
      const game = games.find(value => listingQuery.toLowerCase().replaceAll('é','e').includes(value.toLowerCase()));
      if (game) await findListing(listingQuery, game);
      else say('Which game is ' + listingQuery + ' from? Reply with its catalog name, such as Pokémon or One Piece.');
      return;
    }
    const action = message.replace(/^(?:(?:can|could|would) you\s+)?(?:please\s+)?/i, '');
    if (/^(?:approve|reject|publish|send money)\b|^(?:issue|cancel)\s+(?!status\b)(?:a\s+|the\s+|this\s+)?(?:refund|order|return|cancellation|payment)\b/i.test(action)) {
      say('I can look up refund status and prepare a local listing draft. Managers submit listings from the review screen.'); return;
    }
    const ids = [...new Set(message.match(/\b(?:[0-9]{6,32}|[A-Za-z]{1,4}-?[0-9]{2,32})\b/g) || [])];
    if (refundQuestion || (ids.length && /status|^\s*#?\d{6}/i.test(message)) || waitingForIds || followup) {
      candidatePrompt = null;
      listingQuery = '';
      const lookup = ids.length ? ids : followup && refundContext ? refundIds : [];
      refundContext = false;
      refundIds = [];
      if (!lookup.length) {
        pendingRequested = /\bpending\b/i.test(message);
        waitingForIds = true;
        say('Paste the order IDs, return IDs, or cancellation IDs to look up.');
        return;
      }
      const pendingOnly = /\bpending\b/i.test(message) || (waitingForIds && pendingRequested && !refundQuestion);
      await showRefunds(lookup, pendingOnly);
      return;
    }
    if (listingQuery) {
      await findListing(listingQuery, message.trim().replace(/[?.!]$/,'')); return;
    }
    if (candidatePrompt && draft?.id === candidatePrompt.id && draft.version === candidatePrompt.version && draft.status === 'draft') {
      const variant = message.toLowerCase().replace(/^(?:use|choose|select)\s+(?:the\s+)?/,'').replace(/[.!?]$/,'');
      const index = /^\d+$/.test(variant) ? Number(variant) - 1 : -1;
      const choices = draft.candidates.map((c,i) => ({c,i})).filter(({c,i}) =>
        index >= 0 ? i === index : c.name.toLowerCase().includes(variant));
      if (choices.length === 1) {
        if (dirty) await save();
        hydrate(await api(path('/select'), {version: draft.version, index: choices[0].i}));
        step(2); await loadDefaults();
        say('Prepared ' + draft.fields.product_name + '. Review the image and fields below. Still needed: ' +
          ((draft.missing_defaults || []).join(', ') || 'final review') + '.', draft.id); return;
      }
      say('Choose one of the numbered products or select its catalog card below.'); return;
    }
    say('Ask me to make a listing for a sealed product or check refunds by order or return ID.');
  }
  const conversationKey = 'degen-shop-chat-' + config.userId;
  const app = document.querySelector('.listing-app');
  let conversation, chatVersion = 0, retryTurn = null, resumeRecent = false, chatGeneration = 0, recentRequest = 0;
  const RESUME_WINDOW_MS = 2 * 60 * 60 * 1000;
  function fitComposer() {
    const input = $('assistant-message');
    input.style.height = 'auto';
    input.style.height = input.scrollHeight + 'px';
  }
  function focusChat() {
    // Keep typing on desktop. On touch, do not raise the keyboard uninvited.
    (matchMedia('(pointer: fine)').matches ? $('assistant-message') : $('agent-chat')).focus();
  }
  function scrollToTurn(turn) {
    const chat = $('agent-chat');
    if (turn) chat.scrollTop += turn.getBoundingClientRect().top - chat.getBoundingClientRect().top - 16;
  }
  // The chat and the listing editor are two views of one page, so the
  // conversation, composer text and open draft all survive switching.
  function showView(view, draftId) {
    app.dataset.view = view;
    $('agent-chat').hidden = $('assistant-form').hidden = view !== 'agent';
    $('listing-editor').hidden = view !== 'drafts';
    for (const link of document.querySelectorAll('.agent-views a')) {
      if (link.dataset.view === view) link.setAttribute('aria-current', 'page');
      else link.removeAttribute('aria-current');
    }
    const url = new URL(location.href);
    url.searchParams.delete('view');
    if (view === 'agent') url.searchParams.delete('draft');
    else if (draftId) url.searchParams.set('draft', draftId);
    else if (!url.searchParams.has('draft')) url.searchParams.set('view', 'drafts');
    history.replaceState(null, '', url);
    if (view === 'agent') { fitComposer(); scrollToTurn($('assistant-log').lastElementChild); }
  }
  function openSavedDraft(id) {
    return task(async () => {
      if (dirty && draft?.status === 'draft') await save();
      hydrate(await api('/drafts/' + encodeURIComponent(id)));
      step(draft.status !== 'draft' || draft.assets.designed ? 3 : draft.assets.source ? 2 : 1);
      showView('drafts', id);
      document.querySelector('.agent-views [data-view="drafts"]').focus();
    });
  }
  function spoken(text) {
    const label = document.createElement('span');
    label.className = 'sr-only';
    label.textContent = text;
    return label;
  }
  function addTurn(question) {
    const turn = document.createElement('div'), line = document.createElement('p');
    turn.className = 'chat-turn';
    line.className = 'chat-question';
    line.append(spoken('You: '), question);
    turn.append(line);
    $('assistant-log').append(turn);
    return turn;
  }
  // The server keeps each conversation. This tab only remembers which one is open.
  function openConversation(id) {
    const input = $('assistant-message');
    if (conversation) {
      if (input.value.trim()) chatInputs.set(conversation, input.value);
      else chatInputs.delete(conversation);
    }
    input.value = chatInputs.get(id) || '';
    fitComposer();
    conversation = id;
    chatGeneration += 1;  // Loads started for the previous conversation are now stale.
    sessionStorage.setItem(conversationKey, id);
    chatVersion = 0;
    retryTurn = null;
    $('chat-retry-row').hidden = true;
    syncChatControls();
  }
  function newConversation() {
    activeChatTask += 1;
    chatLoading = false;
    clearNotice('chat');
    openConversation(crypto.randomUUID());
    $('chat-empty').hidden = false;
    $('assistant-message').value = '';
    $('assistant-log').replaceChildren();
    fitComposer();
  }
  async function loadRecentChats() {
    const request = ++recentRequest;
    let listed = [];
    try { listed = (await api('/chat')).conversations || []; }
    catch (error) { return listed; }  // The list is a convenience; the chat still works without it.
    if (request !== recentRequest) return listed;  // A newer list is on its way.
    // Unsent drafts and failed first sends have no server history yet.
    const local = [...new Set([...failedSends.keys(), ...pendingChats.keys(), ...chatInputs.keys()])]
      .filter(id => !listed.some(item => item.conversation === id))
      .map(id => ({conversation: id, title: pendingChats.has(id) ? 'Sending message' : failedSends.has(id) ? 'Send failed' : 'Unsent message'}));
    const buttons = [...local, ...listed.slice(0, 6)].filter(item => item.conversation !== conversation).map(item => {
      const button = document.createElement('button');
      button.type = 'button';
      button.dataset.chat = '';
      button.textContent = item.title;
      button.title = item.title;
      button.onclick = () => chatTask(async () => {
        const generation = chatGeneration;
        const state = await api('/chat/' + encodeURIComponent(item.conversation));
        if (generation !== chatGeneration) return;  // "New chat" was clicked meanwhile.
        openConversation(item.conversation);
        renderChat(state);
        loadRecentChats();
        focusChat();
      }, {load: true});
      return button;
    });
    $('chat-recent-list').replaceChildren(...buttons);
    $('chat-recent').hidden = !buttons.length;
    syncChatControls();
    return listed;
  }
  function resultCard(card) {
    const panel = document.createElement('section');
    panel.className = 'agent-result';
    const title = document.createElement('h3'), metric = document.createElement('strong');
    title.textContent = card.title;
    metric.textContent = card.metric;
    panel.append(title, metric);
    for (const line of card.lines) {
      const detail = document.createElement('div');
      detail.textContent = line;
      panel.append(detail);
    }
    if (card.kind === 'inventory' && Number.isSafeInteger(card.inventory_id) && card.inventory_id > 0) {
      const link = document.createElement('a');
      link.href = '/inventory/' + card.inventory_id;
      link.textContent = 'View inventory';
      panel.append(link);
    }
    return panel;
  }
  function renderChat(state) {
    const failure = failedSends.get(conversation);
    if (failure && state.last_request === failure.turn.request_id) {
      failedSends.delete(conversation);
      if ($('assistant-message').value === failure.turn.message) $('assistant-message').value = '';
      $('chat-retry-row').hidden = true;
      retryTurn = null;
    }
    $('chat-empty').hidden = state.turns.length > 0;
    $('assistant-log').replaceChildren();
    for (const turn of state.turns) {
      const answer = document.createElement('div'), text = document.createElement('p');
      answer.className = 'chat-answer';
      const prose = turn.cards?.length ? turn.notice || '' : turn.answer;
      text.append(spoken('Degen Agent: '), ...prose.split(/(\*\*[^*]+\*\*)/g).map(part => {
        if (!part.startsWith('**') || !part.endsWith('**')) return part;
        const strong = document.createElement('strong');
        strong.textContent = part.slice(2, -2);
        return strong;
      }));
      if (prose) answer.append(text);
      for (const card of turn.cards || []) answer.append(resultCard(card));
      if (turn.draft_id) {
        // The href stays a real deep link; a plain click opens the draft in place.
        const link = document.createElement('a');
        link.className = 'chat-draft';
        link.href = base + '?draft=' + encodeURIComponent(turn.draft_id);
        link.dataset.draft = turn.draft_id;
        link.textContent = 'Open saved draft';
        answer.append(link);
      }
      const sources = Object.entries(turn.sources || {});
      if (sources.length) {
        const row = document.createElement('div'), heading = document.createElement('span');
        row.className = 'chat-sources';
        heading.textContent = 'Sources';
        row.append(heading);
        for (const [name, url] of sources) {
          const link = document.createElement('a');
          link.href = url;
          link.textContent = name;
          if (/^https?:/i.test(url)) { link.target = '_blank'; link.rel = 'noopener noreferrer'; }
          row.append(link);
        }
        answer.append(row);
      }
      addTurn(turn.question).append(answer);
    }
    const sending = pendingChats.get(conversation);
    if (sending && sending.request_id !== state.last_request) {
      $('chat-empty').hidden = true;
      addTurn(sending.message).classList.add('is-pending');
    }
    chatVersion = state.version;
    scrollToTurn($('assistant-log').lastElementChild);
  }
  async function askManager(message) {
    const input = $('assistant-message'), asked = conversation;
    if (retryTurn?.message !== message || retryTurn.conversation !== asked) {
      retryTurn = {conversation: asked, version: chatVersion, request_id: crypto.randomUUID(), message};
    }
    const turn = retryTurn;
    pendingChats.set(asked, turn);
    if (failedSends.get(asked)?.turn.message === input.value) {
      input.value = '';
      fitComposer();
    }
    failedSends.delete(asked);
    chatInputs.delete(asked);
    $('chat-retry-row').hidden = true;
    $('chat-empty').hidden = true;
    $('assistant-log').querySelector('.is-pending')?.remove();
    const pending = addTurn(message);
    pending.classList.add('is-pending');
    scrollToTurn(pending);
    let state;
    try {
      state = await api('/chat', turn);
    } catch (error) {
      // Check for a committed response even if another conversation is open.
      // Show the saved conversation again. If that also fails, keep the first error.
      let saved = null;
      try { saved = await api('/chat/' + asked); } catch (recoveryError) { saved = null; }
      pendingChats.set(asked, null);
      if (saved?.last_request !== turn.request_id) {
        const draft = conversation === asked ? input.value : chatInputs.get(asked);
        failedSends.set(asked, {turn, error: error.message, separateDraft: !!draft && draft !== message});
        if (!chatInputs.has(asked)) chatInputs.set(asked, message);
      }
      if (conversation !== asked) { loadRecentChats(); return; }
      if (saved) {
        renderChat(saved);
        if (saved.last_request === turn.request_id) {
          // The answer finished after all.
          if (input.value === message) input.value = '';
          fitComposer();
          retryTurn = null;
          loadRecentChats();
          return;
        }
        if (saved.version !== turn.version) retryTurn = null;
      } else {
        $('assistant-log').querySelector('.is-pending')?.remove();
        $('chat-empty').hidden = $('assistant-log').childElementCount > 0;
      }
      if (!input.value) input.value = message;
      retryTurn = saved && saved.version !== turn.version ? null : turn;
      fitComposer();
      showRetry(failedSends.get(asked));
      throw error;
    }
    if (retryTurn === turn) retryTurn = null;
    if (conversation === asked) renderChat(state);
    loadRecentChats();
  }
  if (config.managerChat) {
    const plainClick = event => !(event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey);
    $('chat-new').onclick = () => { newConversation(); showView('agent'); loadRecentChats(); focusChat(); };
    $('chat-retry').onclick = () => {
      const failure = failedSends.get(conversation);
      if (!failure?.separateDraft && $('assistant-message').value.trim()) assistantForm.requestSubmit();
      else if (failure && !chatBusy()) chatTask(() => askManager(failure.turn.message));
    };
    for (const link of document.querySelectorAll('.agent-views a')) {
      link.onclick = event => { if (plainClick(event)) { event.preventDefault(); showView(link.dataset.view); } };
    }
    for (const prompt of $('chat-starters').querySelectorAll('button')) {
      prompt.onclick = () => { $('assistant-message').value = prompt.textContent; assistantForm.requestSubmit(); focusChat(); };
    }
    $('assistant-log').addEventListener('click', event => {
      const link = event.target.closest('a[data-draft]');
      if (link && plainClick(event)) { event.preventDefault(); openSavedDraft(link.dataset.draft); }
    });
    $('assistant-message').addEventListener('input', fitComposer);
    const viewport = window.visualViewport;
    if (viewport) {
      // Size the phone layout to the visible area so the on-screen keyboard
      // does not cover the composer. Pinch zoom keeps the last layout size.
      const fitViewport = () => {
        if (Math.abs(viewport.scale - 1) > 0.01) return;
        document.documentElement.style.setProperty('--agent-viewport', Math.floor(viewport.height) + 'px');
        if (app.dataset.view === 'agent') window.scrollTo(0, 0);
      };
      viewport.addEventListener('resize', fitViewport);
      fitViewport();
    }
    conversation = sessionStorage.getItem(conversationKey);
    resumeRecent = !conversation;
    if (!conversation) newConversation();
    const query = new URLSearchParams(location.search);
    showView(query.get('draft') || query.get('view') === 'drafts' ? 'drafts' : 'agent');
  }
  if (assistantForm) $('assistant-message').onkeydown = event => {
    if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
      event.preventDefault();
      assistantForm.requestSubmit();
    }
  };
  if (assistantForm) assistantForm.onsubmit = event => {
    event.preventDefault();
    const input = $('assistant-message'), message = input.value.trim();
    if (!message || (config.managerChat ? chatBusy() : busy)) return;
    input.value = '';
    if (config.managerChat) {
      fitComposer();
      chatTask(() => askManager(message));
      // Clicking Send disables the button; return desktop focus to the composer.
      if (event.submitter && matchMedia('(pointer: fine)').matches) input.focus();
    }
    else { say('You: ' + message); task(() => answer(message)); }
  };
  if (config.managerChat) chatTask(async () => {
    // Send stays off until the saved chat is on screen. A new tab picks up the
    // chat from the last couple of hours, unless "New chat" was clicked first.
    const generation = chatGeneration;
    const recent = (await loadRecentChats())[0];
    if (generation !== chatGeneration) return;
    if (resumeRecent && !$('assistant-message').value && recent
        && Date.now() - Date.parse(recent.updated) < RESUME_WINDOW_MS) {
      openConversation(recent.conversation);
      loadRecentChats();
    }
    const opened = chatGeneration, state = await api('/chat/' + conversation);
    if (opened === chatGeneration) renderChat(state);
  }, {load: true});
  task(async () => {
    await list(); await loadPresets();
    const id = new URLSearchParams(location.search).get('draft');
    if (id) {
      hydrate(await api('/drafts/' + encodeURIComponent(id)));
      step(draft.status !== 'draft' || draft.assets.designed ? 3 : draft.assets.source ? 2 : 1);
    }
  });
})();
