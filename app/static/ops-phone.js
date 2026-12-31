// Preserve the original rows, links, forms and server-side filters. Limit row inspection to static reports.
;(() => {
  // The schedule has a pointerup fallback because WebKit sometimes drops click
  // after a swipe. If both arrive, the click can land on the newly opened sheet.
  const shiftEditor = document.getElementById('sch-modal')
  if (shiftEditor && window.PointerEvent) {
    let fromGrid = false
    document.addEventListener(
      'pointerdown',
      (event) => {
        fromGrid = event.pointerType !== 'mouse' && !!event.target.closest('.sch-cell')
      },
      true,
    )
    document.addEventListener(
      'click',
      (event) => {
        const retargeted = fromGrid && event.detail > 0 && shiftEditor.classList.contains('is-open')
        fromGrid = false
        if (retargeted && event.target.closest('#sch-modal-backdrop, #sch-modal')) {
          event.preventDefault()
          event.stopImmediatePropagation()
        }
      },
      true,
    )
  }
  const create = (tag, cl, text = '') => {
    const node = document.createElement(tag)
    node.className = cl
    node.textContent = text
    return node
  }
  for (const brand of document.querySelectorAll('.pt-mobile-brand-text,.linear-sidebar-brand-text')) {
    if (brand.textContent.trim() === 'Degen') brand.textContent = 'Degen Ops'
  }
  // Keep the desktop introduction available without pushing the work below the fold.
  if (
    [
      '/admin',
      '/admin/home',
      '/status',
      '/admin/health',
      '/admin/debug',
      '/ops-log',
      '/bookkeeping',
    ].includes(location.pathname)
  ) {
    const intro = document.querySelector('.page > section.hero > div:first-child')
    const title = intro?.querySelector(':scope > h1')
    const actions = intro?.querySelector(':scope > .actions')
    if (title && actions && !actions.querySelector('form, input, button')) {
      const details = create('details', 'ow-links')
      details.append(create('summary', '', 'Quick links'), actions)
      const about = intro.querySelector(':scope > p')
      if (about) details.append(about)
      const meta = intro.querySelector('.hero-meta:has(.helper-pill)')
      if (meta) details.append(meta)
      intro.parentElement.classList.add('ow-console')
      title.after(details)
    }
  }
  function filterRows(target, rows, fields, title) {
    const bar = create('label', 'ow-search')
    const filter = create('input', '')
    filter.type = 'search'
    filter.placeholder = 'Filter rows'
    filter.setAttribute('aria-label', 'Filter ' + title)
    const count = create('output', '', rows.length)
    const index = fields.map((cells) => cells.join(' ').toLowerCase())
    filter.oninput = () => {
      const terms = filter.value.trim().toLowerCase().split(/\s+/)
      let matches = 0
      rows.forEach((row, i) => {
        row.hidden = !terms.every((term) => index[i].includes(term))
        if (!row.hidden) matches++
      })
      count.textContent = matches
    }
    bar.append(filter, count)
    target.before(bar)
  }
  const users = document.querySelector('table.ow-users')
  if (users) {
    const rows = Array.from(users.tBodies[0].rows)
    filterRows(
      users,
      rows,
      rows.map((row) =>
        Array.from(row.cells)
          .slice(0, 5)
          .map((td) => td.innerText.trim()),
      ),
      'accounts',
    )
  }
  const report = document.querySelector('[data-ops-report]')
  if (!report) return
  const sheet = create('dialog', 'ow-sheet')
  sheet.setAttribute('aria-label', 'Row details')
  document.body.append(sheet)
  for (const table of document.querySelectorAll('.table-shell table')) {
    const rows = Array.from(table.tBodies[0]?.rows || [])
    const columns = Array.from(table.tHead?.rows[0]?.cells || [], (th) => th.innerText.trim())
    if (
      !rows.length ||
      columns.length < 3 ||
      table.querySelector('button,input,select,textarea,[colspan],[rowspan]')
    )
      continue
    if (rows.some((row) => row.cells.length !== columns.length)) continue
    const fields = rows.map((row) => Array.from(row.cells, (td) => td.innerText.trim()))
    const title = table.closest('section')?.querySelector('.section-title')?.textContent.trim() || 'Report'
    const head = create('th', '', 'View')
    head.scope = 'col'
    table.tHead.rows[0].prepend(head)
    rows.forEach((row, i) => {
      const open = create('button', 'ow-record', '↗')
      open.type = 'button'
      open.setAttribute('aria-label', 'Inspect ' + fields[i][0])
      const cell = create('td', '')
      cell.append(open)
      row.prepend(cell)
      open.onclick = () => {
        const close = create('button', 'ow-record', '×')
        close.type = 'button'
        close.setAttribute('aria-label', 'Close')
        close.onclick = () => sheet.close()
        const top = create('div', 'ow-row')
        top.append(create('strong', '', title), close)
        sheet.replaceChildren(top)
        for (const [j, value] of fields[i].entries()) {
          const detail = create('div', 'ow-row')
          detail.append(create('strong', '', columns[j]), create('span', '', value || '—'))
          sheet.append(detail)
        }
        sheet.showModal()
        sheet.scrollTop = 0
      }
    })
    if (rows.length < 5) continue
    filterRows(table.parentElement, rows, fields, title)
  }
})()
