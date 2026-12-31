// Shared by the embedded pages and the offline phone preview. No API calls or mutations.
;(() => {
  const date = (iso, opts = { month: 'short', day: 'numeric' }) =>
    new Date(iso + 'T12:00Z').toLocaleDateString('en-US', { ...opts, timeZone: 'UTC' })
  const offset = (iso, n) => new Date(Date.parse(iso + 'T12:00Z') + 86400000 * n).toISOString().slice(0, 10)
  const localNow = () => {
    const parts = Object.fromEntries(
      new Intl.DateTimeFormat('en-US', {
        timeZone: 'America/Los_Angeles',
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        hourCycle: 'h23',
      })
        .formatToParts(new Date())
        .map((p) => [p.type, p.value]),
    )
    return {
      day: parts.year + '-' + parts.month + '-' + parts.day,
      minute: 60 * Number(parts.hour) + Number(parts.minute),
    }
  }
  const stamp = (minutes) => {
    const h = Math.floor(minutes / 60) % 24,
      m = minutes % 60
    return (h % 12 || 12) + (m ? ':' + String(m).padStart(2, '0') : '') + (h < 12 ? ' AM' : ' PM')
  }
  const money = (n) => Number(n).toLocaleString('en-US', { style: 'currency', currency: 'USD' })
  const el = (tag, cl = '', text = '') => {
    const item = document.createElement(tag)
    item.className = cl
    item.textContent = text
    return item
  }
  const button = (text, callback, current, label) => {
    const item = el('button', '', text)
    item.type = 'button'
    if (label) item.setAttribute('aria-label', label)
    if (current !== undefined) item.setAttribute('aria-pressed', String(current))
    item.onclick = callback
    return item
  }
  const actionRow = (title, right) => {
    const row = el('div', 'ow-row')
    row.append(el('strong', '', title), right)
    return row
  }
  function calendar(host, model) {
    const { days, rows, closed, today } = model
    if (!days.length) return
    let day = days.includes(today) ? today : days[0]
    let weekly = false
    let clockTimer
    function render() {
      clearTimeout(clockTimer)
      const arrow = el('div', 'ow-arrows')
      for (const dir of [-1, 1]) {
        const prev = dir < 0
        const go = button(
          prev ? '‹' : '›',
          () => {
            const next = offset(day, dir * (weekly ? 7 : 1))
            if (days.includes(next)) {
              day = next
              render()
              return
            }
            const url = new URL(location.href)
            url.searchParams.set('week', prev ? model.prev : model.next)
            url.searchParams.set('focus_day', next)
            if (weekly) url.searchParams.set('view', 'week')
            else url.searchParams.delete('view')
            location.assign(url)
          },
          undefined,
          (prev ? 'Previous ' : 'Next ') + (weekly ? 'week' : 'day'),
        )
        go.disabled = !!model.preview && (weekly || !days.includes(offset(day, dir)))
        arrow.append(go)
      }
      const heading = actionRow(date(days[0]) + ' – ' + date(days[6]), arrow)
      const view = el('div', 'ow-view')
      for (const opt of [false, true])
        view.append(
          button(
            opt ? 'Week' : 'Day',
            () => {
              weekly = opt
              render()
            },
            weekly === opt,
          ),
        )
      const datebar = el('div', 'ow-days')
      for (const [i, d] of days.entries()) {
        const b = button(
          '',
          () => {
            day = d
            weekly = false
            render()
          },
          day === d && !weekly,
          date(d),
        )
        b.append(el('small', '', 'MTWTFSS'[i]), el('b', '', Number(d.slice(-2))))
        datebar.append(b)
      }
      host.replaceChildren(heading, view, datebar)
      if (weekly) {
        for (const d of days) {
          const items = rows.filter((r) => r.day === d)
          const row = button('', () => {
            day = d
            weekly = false
            render()
          })
          row.className = 'ow-week'
          row.append(
            el('strong', '', date(d, { weekday: 'short', day: 'numeric', month: 'short' })),
            el('span', '', items.map((r) => r.name + ' · ' + r.label).join('\n') || 'No entries'),
            el('span', '', '›'),
          )
          host.append(row)
        }
        return
      }
      host.append(el('h3', '', date(day, { weekday: 'long', month: 'short', day: 'numeric' })))
      const entries = rows.filter((x) => x.day === day)
      const isClosed = closed.includes(day)
      if (isClosed) host.append(el('p', 'ow-warn', 'Storefront closed · Check the full grid for changes.'))
      const timed = [],
        unscheduled = []
      for (const r of entries) {
        if (!r.slots.length || (isClosed && r.area === 'Storefront')) {
          unscheduled.push(r)
          continue
        }
        for (const [start, end] of r.slots) timed.push({ ...r, start, end })
      }
      if (!entries.length) host.append(el('p', '', 'No entries for this day.'))
      if (timed.length) {
        timed.sort((a, b) => a.start - b.start || a.end - b.end)
        // Allocate collision-free lanes. Short shifts get a full touch target.
        const t0 = Math.floor(timed[0].start / 60) * 60
        const ends = []
        for (const r of timed) {
          let lane = ends.findIndex((e) => e <= r.start)
          if (lane < 0) lane = ends.length
          r.lane = lane
          ends[lane] = Math.max(r.start + 74, r.end)
        }
        const steps = Math.max(2, Math.ceil((Math.max(...ends) - t0) / 120))
        const height = Math.max(310, steps * 74)
        const at = (t) => ((t - t0) * height) / (steps * 120)
        const chart = el('div', 'ow-grid'),
          labels = el('div', 'ow-times'),
          scroll = el('div', 'ow-lanes'),
          inner = el('div', 'ow-inner')
        inner.style.width = 'max(100%, ' + ends.length * 112 + 'px)'
        inner.style.height = height + 'px'
        for (let i = 0; i <= steps; i++) {
          const t = t0 + 120 * i
          const stampLabel = el('span', '', stamp(t) + (t >= 1440 ? ' +1' : ''))
          stampLabel.style.top = at(t) + 'px'
          labels.append(stampLabel)
          const rule = el('i')
          rule.style.top = at(t) + 'px'
          inner.append(rule)
        }
        const details = el('output', 'ow-detail')
        details.hidden = true
        for (const r of timed) {
          const range = stamp(r.start) + ' – ' + stamp(r.end) + (r.end >= 1440 ? ' +1' : '')
          const b = button(
            '',
            () => {
              details.hidden = false
              details.textContent = r.name + ' · ' + r.area + ' · ' + r.label
              for (const other of inner.querySelectorAll('button'))
                other.setAttribute('aria-pressed', String(b === other))
              details.scrollIntoView({ block: 'nearest' })
            },
            false,
            r.name + ', ' + r.area + ', ' + range,
          )
          b.className = 'ow-shift'
          b.dataset.area = r.area
          b.style.left = (100 * r.lane) / ends.length + '%'
          b.style.width = 'calc(' + 100 / ends.length + '% - 4px)'
          b.style.top = at(r.start) + 'px'
          const h = Math.max(44, at(r.end) - at(r.start) - 3)
          b.style.height = h + 'px'
          b.append(el('strong', '', r.name))
          if (h > 64) b.append(el('span', '', r.area))
          b.append(el('small', '', range))
          inner.append(b)
        }
        const cursor = el('i', 'ow-now')
        function updateClock() {
          const now = model.now || localNow()
          if (day === now.day && now.minute >= t0 && now.minute <= t0 + steps * 120) {
            cursor.style.top = at(now.minute) + 'px'
            inner.append(cursor)
          } else cursor.remove()
          if (!model.preview && host.isConnected) clockTimer = setTimeout(updateClock, 60000)
        }
        updateClock()
        scroll.append(inner)
        chart.append(labels, scroll)
        host.append(chart, details)
      }
      for (const r of unscheduled) host.append(actionRow(r.name, el('span', '', r.area + ' · ' + r.label)))
    }
    if (!model.preview) {
      const params = new URLSearchParams(location.search)
      if (days.includes(params.get('focus_day'))) day = params.get('focus_day')
      weekly = params.get('view') === 'week'
    }
    render()
    if (!model.preview) host.after(el('h3', 'ow-original', 'Full schedule & editing'))
  }

  function report(host, model) {
    const { channels, preview } = model
    const today = preview ? model.today : localNow().day
    const periods = [1, 7, 30, 90]
    let period = periods.find((n) => model.start === offset(today, 1 - n) && model.end === today) || 0
    let current = Math.max(
      0,
      channels.findIndex((c) => c[2].length),
    )
    function render() {
      const filter = el('div', 'ow-period')
      for (const n of periods) {
        filter.append(
          button(
            n + 'D',
            () => {
              if (preview) {
                period = n
                render()
                return
              }
              const url = new URL(location.href)
              url.searchParams.set('start', offset(today, 1 - n))
              url.searchParams.set('end', today)
              location.assign(url)
            },
            period === n,
            'Last ' + n + ' days',
          ),
        )
      }
      const range =
        !model.start && !model.end
          ? 'All dates'
          : period
            ? date(offset(today, 1 - period)) + (period > 1 ? ' – ' + date(today) : '')
            : [model.start || 'Start', model.end || 'Today'].join(' – ')
      const sums = channels.map((c) => (preview ? c[3].slice(-period).reduce((a, b) => a + b, 0) : c[1]))
      const total = preview ? sums.reduce((a, b) => a + b, 0) : model.total
      const title = actionRow('Revenue', el('small', '', range))
      const amount = el('div', 'ow-money', money(total))
      host.replaceChildren(filter, title, amount)
      if (model.filtered) host.append(el('p', 'ow-warn', 'Discord filters applied'))
      const [name, , dates, values] = channels[current]
      let samples = dates
        .map((d, i) => [d, Number(values[i])])
        .filter(([d, v]) => /^\d{4}-\d\d-\d\d$/.test(d) && Number.isFinite(v))
        .sort(([a], [b]) => a.localeCompare(b))
      if (period) {
        const index = new Map(samples)
        if (samples.length)
          samples = Array.from({ length: period }, (_, i) => {
            const d = offset(today, 1 - period + i)
            return [d, index.get(d) ?? 0]
          })
      }
      const chart = el('div', 'ow-plot')
      chart.append(el('p', 'ow-caption', name + (current === 2 ? ' · Daily sales' : ' · Daily net revenue')))
      const cursor = el('output', 'ow-cursor')
      if (samples.length) {
        // Real series only. Never manufacture a comparison or a percentage.
        const scale = samples.map((s) => s[1])
        const low = Math.min(0, ...scale),
          high = Math.max(1, ...scale)
        const x = (i) => (samples.length === 1 ? 190 : 52 + (262 * i) / (samples.length - 1))
        const y = (v) => 14 + (128 * (high - v)) / (high - low)
        const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg')
        svg.setAttribute('viewBox', '0 0 324 172')
        svg.setAttribute('aria-hidden', 'true')
        function add(tag, attrs, text = '') {
          const s = document.createElementNS(svg.namespaceURI, tag)
          for (const [k, v] of Object.entries(attrs)) s.setAttribute(k, v)
          s.textContent = text
          svg.append(s)
          return s
        }
        for (let i = 0; i < 4; i++) {
          const v = low + ((high - low) * i) / 3
          add('line', { x1: 52, y1: y(v), x2: 314, y2: y(v), stroke: 'var(--ow-border)' })
          add(
            'text',
            { x: 45, y: y(v) + 3, 'text-anchor': 'end' },
            v.toLocaleString('en-US', {
              style: 'currency',
              currency: 'USD',
              notation: 'compact',
              maximumFractionDigits: 1,
            }),
          )
        }
        add('polyline', {
          points: samples.map(([, v], i) => x(i) + ',' + y(v)).join(' '),
          fill: 'none',
          stroke: 'var(--ow-line)',
          'stroke-width': 2.3,
          'stroke-linejoin': 'round',
        })
        const labels = Math.min(samples.length, 4)
        for (let i = 0; i < labels; i++) {
          const idx = Math.round((i * (samples.length - 1)) / Math.max(1, labels - 1))
          add(
            'text',
            { x: x(idx), y: 165, 'text-anchor': i === labels - 1 ? 'end' : 'middle' },
            date(samples[idx][0], { month: 'numeric', day: 'numeric' }),
          )
        }
        const dot = add('circle', {
          r: 4,
          fill: 'var(--ow-line)',
          stroke: 'var(--ow-bg)',
          'stroke-width': 1.6,
        })
        const slider = el('input', 'ow-scrub')
        slider.type = 'range'
        slider.min = '0'
        slider.max = String(samples.length - 1)
        slider.setAttribute('aria-label', name + ' daily value')
        function show(index) {
          const [d, v] = samples[index]
          dot.setAttribute('cx', x(index))
          dot.setAttribute('cy', y(v))
          slider.value = String(index)
          cursor.textContent = date(d, { month: 'short', day: 'numeric', year: 'numeric' }) + ' · ' + money(v)
          slider.setAttribute('aria-valuetext', cursor.textContent)
        }
        slider.oninput = () => show(Number(slider.value))
        show(samples.length - 1)
        chart.append(svg, cursor, slider)
      } else chart.append(el('p', '', 'No daily data for this period.'))
      host.append(chart, el('h3', '', 'By channel'))
      const icons = [
        'M10 4v10a3 3 0 1 1-3-3m3-7q1 5 6 5',
        'M4 6h12l2 12H2L4 6M7 8V5a3 3 0 1 1 6 0v3',
        'M3 4h14v11H9l-5 3v-3H3z M6 9h8M6 12h5',
      ]
      for (const [i, c] of channels.entries()) {
        const b = button(
          '',
          () => {
            current = i
            render()
          },
          i === current,
        )
        b.className = 'ow-channel'
        const symbol = el('span')
        symbol.innerHTML =
          '<svg width="20" height="20" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="' +
          icons[i] +
          '"/></svg>'
        b.append(symbol, el('span', '', c[0]), el('strong', '', money(sums[i])))
        host.append(b)
      }
      host.append(
        el(
          'p',
          'ow-caption',
          'TikTok and Shopify net revenue plus Discord operating inflows. Select a channel to inspect the trend.',
        ),
      )
    }
    render()
  }
  window.opsWork = { calendar, report }
  for (const host of document.querySelectorAll('[data-ops-calendar],[data-ops-report]')) {
    const model = JSON.parse(host.querySelector('script').textContent)
    const isCalendar = host.hasAttribute('data-ops-calendar')
    if (isCalendar) calendar(host, model)
    else report(host, model)
  }
})()
