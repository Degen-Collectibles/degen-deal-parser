import { Capacitor, SystemBars, SystemBarsStyle } from '@capacitor/core'
import {
  House as home,
  CalendarDays as calendar,
  Clock3 as clock,
  ClipboardList as requests,
  Grid2X2 as grid,
  Bell as bell,
  ArrowUpRight as arrow,
  ChevronRight as next,
  ArrowRight as go,
  ArrowLeft as back,
  Package as box,
  ScanLine as scan,
  FileText as file,
  CircleHelp as help,
  Wallet as wallet,
  Boxes as boxes,
  MapPin as pin,
  ChartNoAxesColumn as chart,
  RefreshCw as refresh,
  Check as check,
  Users as users,
  ListChecks as list,
  User as user,
  Lock as lock,
  Plus as plus,
  Play as play,
  LogOut as logout,
  X as close,
  Sun as sun,
  Moon as moon,
  Search as search,
  Settings2 as prefs,
  Layers as layers,
  CalendarClock as change,
  ChevronDown as down,
  Truck as truck,
  Send as send,
  Inbox as inbox,
} from 'lucide'
import { fixture, reviewSample, decideSample, deliverySample } from './demo.js'
import {
  call,
  listen,
  register,
  site,
  unregister,
  shareInstall,
  installLink,
  phonePermission,
  noteTap,
} from './api.js'

const icons = {
  home,
  calendar,
  clock,
  requests,
  grid,
  bell,
  arrow,
  next,
  go,
  back,
  box,
  scan,
  file,
  help,
  wallet,
  boxes,
  pin,
  chart,
  refresh,
  check,
  users,
  list,
  user,
  lock,
  plus,
  play,
  logout,
  close,
  sun,
  moon,
  search,
  prefs,
  layers,
  change,
  down,
  truck,
  send,
  inbox,
}
const tabs = [
  ['home', 'Home', 'home'],
  ['schedule', 'Schedule', 'calendar'],
  ['hours', 'Hours', 'clock'],
  ['requests', 'Requests', 'requests'],
  ['more', 'More', 'grid'],
]
const designs = [
  ['b', 'After Hours', 'Dark · Default'],
  ['c', 'Horizon', 'Light mode'],
]
const $ = (id) => document.getElementById(id),
  root = $('root'),
  sheet = $('sheet')
const esc = (v) =>
  String(v ?? '').replace(
    /[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c],
  )
const icon = (key, size = 20) =>
  `<svg class="icon" width="${size}" height="${size}" viewBox="0 0 24 24" stroke="currentColor" fill="none" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${(
    icons[key] || icons.file
  )
    .map(
      ([tag, attr]) =>
        `<${tag} ${Object.entries(attr)
          .map(([k, v]) => `${k}="${v}"`)
          .join(' ')}/>`,
    )
    .join('')}</svg>`
const btn = (action, content, cl = '', label = '') =>
  `<button type="button" class="${cl}" data-do="${esc(action)}" ${label ? 'aria-label="' + esc(label) + '"' : ''}>${content}</button>`
const date = (day, opts = { month: 'short', day: 'numeric' }) =>
  new Date(day + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...opts })
const shiftDay = (day, n) => new Date(Date.parse(day + 'T12:00Z') + n * 86400000).toISOString().slice(0, 10)
const time = (t) =>
  `${Number(t.slice(0, 2)) % 12 || 12}${t.slice(2) === ':00' ? '' : t.slice(2)} ${+t.slice(0, 2) < 12 ? 'AM' : 'PM'}`
const hours = (seconds) =>
  Math.floor(seconds / 3600) + 'h ' + String(Math.floor(seconds / 60) % 60).padStart(2, '0') + 'm'
const line = (action, symbol, title, sub = '', extra = '', cl = '') =>
  btn(
    action,
    `<span class="tile">${icon(symbol, 21)}</span><span class="grow"><b>${esc(title)}</b>${sub ? `<small>${esc(sub)}</small>` : ''}</span>${extra || icon('next', 17)}`,
    'line ' + cl,
  )
const empty = (t) => `<p class="empty">${esc(t)}</p>`
const heading = (t, control = '') => `<div class="heading"><h2>${esc(t)}</h2>${control}</div>`
const field = (k, label, attr = 'required') => `<label>${label}<input name="${k}" ${attr}></label>`
const only = (d) => (d === 'c' ? 'c' : 'b')
let theme = only(localStorage.getItem('ops.appearance')),
  data = __DEMO__ ? fixture() : null,
  page = 'home',
  role = 'Employee'
const installation = () => {
  let id = localStorage.getItem('ops.installation')
  if (!/^[0-9a-f]{64}$/.test(id || '')) {
    id = Array.from(crypto.getRandomValues(new Uint8Array(32)), (n) => n.toString(16).padStart(2, '0')).join(
      '',
    )
    localStorage.setItem('ops.installation', id)
  }
  return id
}
const savedRole = localStorage.getItem('ops.testRole')
let sessionGeneration = 0,
  signingOut = false
let desiredRole = ['employee', 'manager', 'admin'].includes(savedRole) ? savedRole : ''
let permission = 'unknown',
  toolOpen = false,
  retrying = false,
  refreshAfter = false,
  confirmedPage = ''
let pending = '',
  pendingReceipt = '',
  lastRegistration = '',
  compare = false,
  tabDay = '',
  working = false,
  noticeTimer,
  tokenUser = null,
  refreshing = false,
  unconfirmed = false
const view = matchMedia('(min-width: 1030px)')
function toast(msg) {
  $('toast').textContent = msg
  clearTimeout(noticeTimer)
  noticeTimer = setTimeout(() => {
    $('toast').textContent = ''
  }, 4000)
}
function popup(title, content, form = '', label = '') {
  sheet.className = theme
  sheet.innerHTML = `<div class="top"><h2>${esc(title)}</h2>${btn('close', icon('close'), 'round', 'Close')}</div>${form ? `<form data-form="${form}">${content}<div class="error" role="alert"></div><button class="primary">${label || (form === 'shipment' ? 'Save shipment' : 'Submit request')} ${icon('go')}</button></form>` : content}`
  if (!sheet.open) sheet.showModal()
}
function art(d) {
  if (d === 'b')
    return `<svg viewBox="0 0 156 180" class="fan" aria-hidden="true"><g transform="rotate(23 95 90)">${Array.from({ length: 13 }, (_, i) => `<rect x="${10 + i * 3.7}" y="${58 - i * 3.7}" width="96" height="123" rx="10" fill="#c2fa58" stroke="#142016" stroke-width="1.6"/>`).join('')}
    <path fill="#152316" d="M106 25Q109 66 143 72Q109 73 106 117Q101 76 68 72Q102 67 106 25Z"/><path fill="#152316" d="M78 19Q79 33 92 34Q79 36 78 50Q77 36 64 34Q77 33 78 19Z"/></g></svg>`
  return `<svg class="hills" viewBox="0 0 390 155" preserveAspectRatio="none" aria-hidden="true"><circle fill="#fff7bf" cx="311" cy="49" r="33"/>
    <path fill="#a2d4fb" d="M0 98C130 58 160 108 247 68S350 20 390 38V155H0Z"/>
    <path fill="#649ff2" d="M0 80C127 57 197 134 292 85S350 63 390 53V155H0Z"/>
    <path fill="#376dea" d="M0 119C78 65 210 133 295 100S339 92 390 77V155H0Z"/>
    <path fill="#234bd2" d="M0 138Q110 99 184 122T390 98V155H0Z"/></svg>`
}
function week() {
  let monday = shiftDay(data.today, -((new Date(data.today + 'T12:00Z').getUTCDay() + 6) % 7))
  return `<div class="week">${Array.from({ length: 7 }, (_, i) => {
    let day = shiftDay(monday, i),
      active = day === (tabDay || data.today)
    return btn(
      'day:' + day,
      `<small>${'MTWTFSS'[i]}</small><b>${+day.slice(-2)}</b><i class="${data.shifts.some((s) => s.day === day) ? 'dot' : ''}"></i>`,
      active ? 'sel' : '',
      date(day),
    )
  }).join('')}</div>`
}
const allow = (p) => data?.pages.includes(p)
const can = (a) => data?.actions.includes(a)
const unread = () => data.inbox.filter((n) => n.unread).length
function hero(d) {
  let s = data.shifts.find((s) =>
    s.uncertain ? s.day >= data.today : Date.parse(s.until) > Date.parse(data.now),
  )
  if (!allow('schedule')) return ''
  if (s?.uncertain)
    return btn(
      'schedule',
      art(d) +
        '<span class="over">Check schedule · ' +
        date(s.day) +
        '</span><div class="shift-time uncertain">' +
        esc(s.label) +
        '</div><span class="hero-link">Confirm time with your manager ' +
        icon('arrow', 16) +
        '</span>',
      'hero',
    )
  const current = s && Date.parse(s.at) <= Date.parse(data.now)
  const label = !s
    ? 'Schedule'
    : current
      ? 'On shift'
      : s.day === data.today
        ? 'Next shift today'
        : 'Next shift · ' + date(s.day)
  const meta = s
    ? `<span class="place">${icon('pin', 15)} ${esc(s.area)}${s.end <= s.start ? ' · Overnight' : ''}</span>`
    : ''
  const duration = s
    ? `<div class="shift-time">${time(s.start)} <em>–</em> ${time(s.end)}</div>`
    : '<div class="shift-time">No shift posted</div>'
  return btn(
    'schedule',
    `${art(d)}<span class="over">${d === 'b' ? '<i class="live"></i>' : ''}${esc(label)}</span>${duration}${meta}<span class="hero-link">View schedule ${icon('arrow', 16)}</span>`,
    'hero',
  )
}
function homePage(d) {
  let name = data.name.split(' ')[0]
  const greeting = d === 'b' ? `<h1>Today<span>.</span></h1>` : `<h1>Hi, ${esc(name)}</h1>`
  const desc = `<div class="day">${date(data.today, { weekday: 'long', month: 'long', day: 'numeric' })}</div>`
  const personal = allow('hours')
    ? btn(
        'hours',
        `<span class="badge">${icon('clock', 20)}</span><span class="grow"><small>This week</small><b>${data.hours === null ? 'Unavailable' : hours(data.hours.reduce((n, v) => n + v.seconds, 0))}</b></span><span class="tag">${esc(data.clock)}</span>${icon('next', 16)}`,
        'summary',
      )
    : ''
  const alerts = allow('inbox')
    ? heading('Updates', btn('inbox', 'View all ' + icon('go', 15), 'link')) +
      `<section>${
        data.inbox
          .slice(0, 2)
          .map((n, i) => note(n, i, true))
          .join('') || empty('You’re all caught up.')
      }</section>`
    : ''
  const quick = data.tools
    .map((t, i) => ({ ...t, i }))
    .filter((t) =>
      [
        'Team schedule',
        'Shift Tracker',
        'Employees',
        'Permissions',
        'Payroll',
        'Payroll Export',
        'Reports',
        'Financial reports',
      ].includes(t.label),
    )
  const lead = ['Manager', 'Admin', 'Reviewer'].includes(data.role)
  const desk =
    lead && quick.length
      ? heading(data.role === 'Admin' ? 'Admin shortcuts' : 'Team tools') +
        '<div class="desk">' +
        quick
          .slice(0, 6)
          .map((t) => btn('tool:' + t.i, icon(t.icon, 22) + esc(t.label)))
          .join('') +
        '</div>'
      : ''
  const team =
    data.queue.length || can('shipments')
      ? heading('Team today') +
        '<section>' +
        data.queue
          .slice(0, 2)
          .map((q, i) => line('queue:' + i, 'users', q.title, q.detail))
          .join('') +
        (can('shipments') ? line('add', 'plus', 'Add shipment') : '') +
        '</section>'
      : ''
  return `<div class="hello">${greeting + desc}</div>${d === 'c' && allow('schedule') ? week() : ''}${hero(d)}${personal}${team}${desk}${alerts}${d === 'b' && allow('schedule') ? heading('Your week') + week() : ''}`
}
function note(n, i, short = false) {
  const sym = { schedule: 'change', shipments: 'box', requests: 'requests', hours: 'clock' }[n.page] || 'bell'
  return line(
    'note:' + i,
    sym,
    n.title,
    short ? n.when_label : n.snippet,
    `${n.unread ? '<i class="new"></i>' : ''}${icon('next', 16)}`,
  )
}
const portal = (path, title = 'Open full view') =>
  __DEMO__ || data?.testRole ? '' : btn('web:' + path, esc(title) + icon('arrow', 17), 'secondary')
function detail() {
  if (page === 'inbox')
    return (
      heading(unread() + ' unread', btn('prefs', icon('prefs', 19) + ' Alerts', 'link')) +
      (unread() ? btn('read-all', 'Mark all as read', 'link') : '') +
      '<section>' +
      (data.inbox.map((n, i) => note(n, i)).join('') || empty('You’re all caught up.')) +
      '</section>' +
      portal('/team/inbox', 'Full inbox')
    )
  if (page === 'schedule') {
    const rows = data.shifts
      .map((s, i) => ({ ...s, i }))
      .filter((s) =>
        tabDay ? s.day === tabDay : s.day >= data.today || Date.parse(s.until) > Date.parse(data.now),
      )
    return (
      week() +
      heading(
        tabDay ? date(tabDay, { weekday: 'long', day: 'numeric', month: 'short' }) : 'Upcoming shifts',
        tabDay ? btn('all', 'All shifts', 'link') : '',
      ) +
      `<section>${rows.map((s) => (s.uncertain ? line('shift:' + s.i, 'calendar', s.label, date(s.day) + ' · Confirm time with your manager') : line('shift:' + s.i, 'calendar', time(s.start) + ' – ' + time(s.end), date(s.day) + ' · ' + s.area + (s.start >= s.end ? ' · Overnight' : '')))).join('') || empty('No shifts posted for this period.')}</section>` +
      portal('/team/schedule', 'Full team schedule')
    )
  }
  if (page === 'hours')
    return (
      heading('This week') +
      `<section>${data.hours?.map((h) => `<div class="line"><span class="grow">${date(h.day, { weekday: 'short', month: 'short', day: 'numeric' })}</span><b>${hours(h.seconds)}</b></div>`).join('') || empty(data.hours === null ? 'Clockify data is unavailable.' : 'No recorded hours.')}</section><p>Clock in and out on the shop iPad. Check with a manager if any hours look wrong.</p>` +
      portal('/team/hours', 'Hours history')
    )
  if (page === 'requests')
    return (
      (can('timeoff') ? btn('timeoff', icon('calendar') + ' Request time off', 'primary') : '') +
      (can('supply') ? btn('supply', icon('plus') + ' Request supplies', 'secondary') : '') +
      heading('My requests') +
      '<section>' +
      (data.requests
        .map((r, i) =>
          line(
            'request:' + i,
            r.kind === 'timeoff' ? 'calendar' : 'box',
            r.title,
            r.detail,
            `<span class="tag">${esc(r.status)}</span>`,
          ),
        )
        .join('') || empty('No requests yet.')) +
      '</section>' +
      portal('/team/requests', 'All requests')
    )
  if (page === 'shipments')
    return (
      (can('shipments') ? btn('add', icon('plus') + ' Add shipment', 'primary') : '') +
      heading('Deliveries') +
      '<section>' +
      (data.shipments
        .map((s, i) => line('shipment:' + i, 'truck', s.title, date(s.day) + ' · ' + s.status))
        .join('') || empty('No deliveries assigned.')) +
      '</section>'
    )
  return (
    heading(data.role + ' tools') +
    `<label class="search">${icon('search', 18)}<input type="search" id="find" placeholder="Find a tool" aria-label="Find a tool" autocomplete="off"></label>` +
    '<div id="tool-list">' +
    toolList() +
    '</div>' +
    heading('Settings') +
    '<section>' +
    settingsRows() +
    '</section>'
  )
}
function settingsRows() {
  return (
    line('design', 'layers', 'Appearance', designs.find((t) => t[0] === theme)[1]) +
    (allow('inbox') && !data.testRole ? line('prefs', 'bell', 'Notifications') : '') +
    (data.ownerPilot || data.testRole
      ? line('accounts', 'users', 'Test accounts', 'Employee, manager and admin')
      : '') +
    (data.ownerPilot ? line('pilot', 'send', 'Test notifications', 'Only on this phone') : '') +
    (data.canShareApp || data.ownerPilot
      ? line(
          'install',
          'go',
          'Share Degen Ops',
          data.canShareApp ? 'For existing team members' : 'Available after the pilot',
        )
      : '') +
    (__DEMO__ ? '' : line('refresh', 'refresh', 'Refresh data') + line('logout', 'logout', 'Sign out'))
  )
}
function toolList(query = '') {
  const groups = new Map()
  const matches = (text) => text.toLowerCase().includes(query.trim().toLowerCase())
  const add = (group, label, row) => {
    if (!matches(group + ' ' + label)) return
    if (!groups.has(group)) groups.set(group, [])
    groups.get(group).push(row)
  }
  if (allow('shipments'))
    add('Operations', 'Incoming shipments', line('shipments', 'truck', 'Incoming shipments'))
  data.tools.forEach((t, i) => add(t.group || 'Operations', t.label, line('tool:' + i, t.icon, t.label)))
  return (
    Array.from(groups, ([label, rows]) => `<h3>${esc(label)}</h3><section>${rows.join('')}</section>`).join(
      '',
    ) || empty('No matching tools.')
  )
}
const modeButton = (d) =>
  btn(
    'theme:' + (d === 'b' ? 'c' : 'b'),
    icon(d === 'b' ? 'sun' : 'moon'),
    'round',
    d === 'b' ? 'Switch to light mode' : 'Switch to dark mode',
  )
function phone(d) {
  const title = Object.fromEntries(tabs)[page] || { inbox: 'Inbox', shipments: 'Shipments' }[page]
  const brand = `<div class="brand"><i class="ops-badge" aria-hidden="true"></i>Degen <span>Ops</span></div>`
  const head = `<header>${page === 'home' ? brand : btn('home', icon('back'), 'round', 'Back to home') + '<h1>' + title + '</h1>'}<div class="right">${modeButton(d)}${allow('inbox') && page !== 'inbox' ? btn('inbox', icon('bell', 21) + (unread() ? '<i class="new"></i>' : ''), 'round', 'Inbox') : ''}${btn(
    'account',
    esc(
      data.name
        .split(' ')
        .map((n) => n[0])
        .slice(0, 2)
        .join(''),
    ),
    'avatar',
    'Account',
  )}</div></header>`
  return `<article class="${d}" data-theme="${d}">${head}${data.testRole ? btn('accounts', 'Test account · ' + esc(data.role) + ' &nbsp; / &nbsp; Switch', 'test-team') : ''}<div class="scroll">${needsRenewal() || (!data.testRole && permission === 'denied' && data.pushReady) ? line('prefs', 'bell', permission === 'denied' ? 'Notifications blocked in phone settings' : 'Enable notifications again', 'Check phone settings') : ''}${page === 'home' ? homePage(d) : detail()}</div><nav>${tabs
    .filter(([p]) => allow(p))
    .map(([p, label, k]) => btn(p, icon(k, 21) + label, page === p ? 'active' : ''))
    .join('')}</nav></article>`
}
function render() {
  if (!data || retrying) return
  if (!allow(page)) page = 'home'
  const gallery = compare && view.matches
  const studio = __DEMO__
    ? `<div class="studio"><div class="word">${icon('layers', 22)} Degen Ops <span> / Preview</span></div><div class="choices">${view.matches ? btn('compare', 'Compare', compare ? 'picked' : '') : ''}${designs.map(([d, t]) => btn('theme:' + d, d === 'b' ? 'Dark' : 'Light', !gallery && theme === d ? 'picked' : '')).join('')}</div><label class="role">${icon('user', 16)}<select aria-label="Preview role" id="role">${['Employee', 'Manager', 'Admin'].map((r) => `<option ${role === r ? 'selected' : ''}>${r}</option>`).join('')}</select></label></div>`
    : ''
  root.className = __DEMO__ ? 'demo' : 'staff'
  root.innerHTML =
    studio +
    `<div class="deck ${gallery ? 'gallery' : ''}">${designs
      .filter(([d]) => gallery || d === theme)
      .map(
        ([d, t, sub]) =>
          `<div class="frame">${gallery ? btn('theme:' + d, `<strong>${d.toUpperCase()}</strong> ${t}<small>${sub}</small>${icon('arrow', 16)}`, 'caption') : ''}${phone(d)}</div>`,
      )
      .join('')}</div>` +
    (__DEMO__
      ? '<footer>Interactive preview · Sample data only · Changes reset when you reload</footer>'
      : '')
}

function showLogin(msg = '') {
  data = null
  review = null
  lastRegistration = ''
  tokenUser = null
  page = 'home'
  sheet.close()
  sheet.replaceChildren()
  root.className = 'staff'
  root.innerHTML = `<article class="${theme}"><div class="scroll"><div class="login"><div class="top"><div class="brand"><i class="ops-badge" aria-hidden="true"></i>Degen Ops</div>${modeButton(theme)}</div>
    <h1>Team sign in</h1><p>Use the same username and password as the Degen Team website.</p>${msg ? btn('refresh', 'Retry connection', 'secondary') + btn('reset-session', 'Sign out of this device', 'secondary') : ''}
    <form data-form="login">${field('username', 'Username', 'autocomplete="username" autocapitalize="none" required')}${field('password', 'Password', 'type="password" autocomplete="current-password" required')}
    <div class="error" role="alert">${esc(msg)}</div><button class="primary">Sign in ${icon('go')}</button></form>
    ${portal('/team/password/forgot', 'Forgot password?')}</div></div></article>`
}
function rememberRole(next) {
  desiredRole = next || ''
  if (desiredRole) localStorage.setItem('ops.testRole', desiredRole)
  else localStorage.removeItem('ops.testRole')
}
function forgetPhone() {
  localStorage.removeItem('ops.alertOwner')
  lastRegistration = ''
  tokenUser = null
}
function needsRenewal() {
  return (
    data &&
    !data.testRole &&
    data.pushReady &&
    !data.push &&
    (data.renewPush || localStorage.getItem('ops.alertOwner') === String(data.user))
  )
}
function workCall(route, body) {
  return call(data?.testRole ? 'pilot/roles/' + data.testRole + '/' + route : route, body)
}
function showRetry(message) {
  retrying = true
  sheet.close()
  sheet.replaceChildren()
  const label = desiredRole ? 'Test account · ' + desiredRole : 'Degen Ops'
  root.innerHTML = `<article class="${theme}"><div class="scroll"><div class="login"><h1>${esc(label)}</h1><p role="alert">${esc(message)}</p>${btn('refresh', 'Retry connection', 'primary')}${btn('reset-session', 'Sign out of this device', 'secondary')}</div></div></article>`
}

let currentRefresh
async function load(nextRole = desiredRole) {
  if (__DEMO__ || signingOut) return
  if (refreshing) {
    refreshAfter = true
    return currentRefresh
  }
  currentRefresh = refreshDashboard(nextRole)
  return currentRefresh
}

async function refreshDashboard(nextRole) {
  refreshing = true
  const generation = sessionGeneration
  rememberRole(nextRole)
  try {
    const { signed } = await call('session')
    if (generation !== sessionGeneration) return
    if (!signed) {
      if (localStorage.getItem('ops.alertOwner')) {
        await call('device/release', { installation: installation() })
        await unregister().catch(() => {})
      }
      retrying = false
      return showLogin()
    }
    const result = await call(nextRole ? 'pilot/roles/' + nextRole + '/dashboard' : 'dashboard')
    if (generation !== sessionGeneration) return
    if ((result.data.testRole || '') !== (nextRole || ''))
      throw Error('Could not verify this account. Please retry.')
    const updated = result.data
    if (updated.unconfirmedShifts?.length) {
      updated.shifts = updated.shifts
        .concat(updated.unconfirmedShifts.map((s) => ({ ...s, uncertain: true })))
        .sort((a, b) => a.day.localeCompare(b.day) || Number(!!b.uncertain) - Number(!!a.uncertain))
    }
    const switching = !data || updated.user !== data.user || updated.role !== data.role
    if (switching) {
      review = null
      sheet.close()
      sheet.replaceChildren()
      tabDay = ''
      page = 'home'
      tokenUser = null
    }
    if (!updated.testRole && updated.pushReady) {
      permission = await phonePermission()
      if (updated.push && permission === 'denied') {
        tokenUser = null
        await call('device', { enable: false, installation: installation() })
        await unregister().catch(() => {})
        updated.push = false
        lastRegistration = ''
      }
    }
    if (generation !== sessionGeneration) return
    // A sheet may still reference an index in the previous dashboard.
    if (sheet.open && !switching && !pending) {
      sheet.addEventListener(
        'close',
        () => {
          if (!sheet.open && !working && !refreshing) load()
        },
        { once: true },
      )
      return
    }
    const samePage = !switching && !pending && !retrying
    const scroll = samePage && document.querySelector('article .scroll')?.scrollTop
    const search = samePage && $('find')?.value
    data = updated
    retrying = unconfirmed = false
    if (pending && !data.testRole && !toolOpen) {
      page = allow(pending) ? pending : 'home'
      confirmedPage = page === pending ? page : ''
      pending = ''
      tabDay = ''
    }
    render()
    if (search && $('find')) {
      $('find').value = search
      $('tool-list').innerHTML = toolList(search)
    }
    if (scroll) document.querySelector('article .scroll').scrollTop = scroll
    if (!data.testRole && !toolOpen && !sheet.open) await confirmOpened()
    if (generation !== sessionGeneration) return
    if (
      data.push &&
      permission === 'granted' &&
      lastRegistration !== data.user &&
      Capacitor.isNativePlatform()
    ) {
      lastRegistration = tokenUser = data.user
      localStorage.setItem('ops.alertOwner', String(data.user))
      register(false).catch(() => {
        lastRegistration = ''
        toast('Could not refresh notifications.')
      })
    }
  } catch (e) {
    if (generation === sessionGeneration) showRetry(e.message)
  } finally {
    refreshing = false
    if (refreshAfter) {
      refreshAfter = false
      if (!sheet.open && !retrying) await load()
    }
  }
}
async function save(route, body, simulate) {
  if (__DEMO__) simulate()
  else {
    if (unconfirmed) throw Error('Refresh before sending another update.')
    try {
      await workCall(route, body)
    } catch (e) {
      if (e.message.includes('confirm')) unconfirmed = true
      throw e
    }
  }
  sheet.close()
  if (__DEMO__) render()
  else await load()
}
function goto(p) {
  sheet.close()
  sheet.replaceChildren()
  tabDay = ''
  page = allow(p) ? p : 'home'
  render()
}
function shipmentForm(s) {
  const d = s?.day || data.today
  popup(
    s ? 'Update delivery' : 'Add shipment',
    `<input type="hidden" name="id" value="${s?.id || ''}"><input type="hidden" name="version" value="${s?.version || 0}">
    ${field('title', 'Shipment', `maxlength="100" required value="${esc(s?.title)}"`)}
    ${field('day', 'Expected arrival', `type="date" required value="${esc(d)}"`)}
    ${field('detail', 'Receiving notes', `maxlength="300" value="${esc(s?.detail)}"`)}
    ${s ? '<label>Status<select name="status"><option value="expected">Expected</option><option value="arrived">Arrived</option><option value="cancelled">Cancelled</option></select></label>' : `<fieldset><legend>Notify</legend>${data.people.map((p) => `<label><input name="people" type="checkbox" value="${p.id}" ${data.people.length === 1 ? 'checked' : ''}>${esc(p.name)}</label>`).join('')}</fieldset>`}
    <p>${data.testRole ? 'Only the selected test accounts will see this delivery.' : 'Updates notify the selected staff.'}</p>`,
    'shipment',
  )
}
let review = null
async function openQueue(item) {
  const result = __DEMO__ ? reviewSample(item) : await workCall('queue/' + item.kind)
  review = { ...result, item }
  popup(
    item.title,
    '<section>' +
      (review.rows.map((row, i) => line('review:' + i, 'user', row.name, row.title)).join('') ||
        empty('No requests waiting.')) +
      '</section>' +
      portal(item.href, 'Full queue'),
  )
}
function chooseDecision(index, decision) {
  if (!review?.decide) return
  const { item, rows } = review,
    row = rows[index]
  const approve = decision === 'approve'
  const label = approve ? 'Approve request' : 'Deny request'
  popup(
    label,
    `<p>${esc(row.name)} · ${esc(row.title)}</p>` +
      (approve && !data.testRole && item.kind === 'timeoff'
        ? '<p>Approving this updates the team schedule.</p>'
        : '') +
      (item.kind === 'timeoff' || !approve
        ? '<label>Note to employee (optional)<textarea name="notes" maxlength="2000" rows="3"></textarea></label>'
        : ''),
    'decision',
    label,
  )
  const form = sheet.querySelector('form')
  form.dataset.index = index
  form.dataset.decision = decision
}
async function openTool(path) {
  if (data?.testRole) throw Error('Return to your real account to open the website.')
  const previous = data?.user
  sheet.close()
  sheet.replaceChildren()
  root.inert = true
  root.setAttribute('aria-busy', 'true')
  try {
    toolOpen = true
    try {
      await site(path)
    } finally {
      toolOpen = false
    }
    const offset = pending ? 0 : document.querySelector('article .scroll')?.scrollTop || 0
    const query = $('find')?.value
    await load()
    if (data && previous === data.user) {
      if (query && $('find')) {
        $('find').value = query
        $('tool-list').innerHTML = toolList(query)
      }
      document.querySelector('article .scroll').scrollTop = offset
    }
  } finally {
    root.inert = false
    root.removeAttribute('aria-busy')
  }
}
async function action(cmd) {
  const [a, k] = cmd.split(':')
  if (a === 'close') return sheet.close()
  if (a === 'web') return openTool(cmd.slice(4))
  if (a === 'refresh') {
    sheet.close()
    return load()
  }
  if ((a === 'reset-session' || a === 'logout') && !__DEMO__) {
    signingOut = true
    sessionGeneration++
    tokenUser = null
    refreshAfter = false
    try {
      await call('session')
      await call('logout', { installation: installation() })
      forgetPhone()
      rememberRole('')
      pending = pendingReceipt = confirmedPage = ''
      retrying = false
      showLogin()
      await unregister().catch(() => toast('Signed out. Check phone settings.'))
    } catch {
      showRetry('Sign-out could not be confirmed. Reconnect and sign out again.')
    } finally {
      signingOut = false
    }
    return
  }
  if (a === 'compare') {
    compare = true
    render()
    return
  }
  if (a === 'theme') {
    theme = only(k)
    compare = false
    localStorage.setItem('ops.appearance', theme)
    sheet.close()
    setAppearance()
    if (!data) {
      root.querySelector('article').className = theme
      root.querySelector('.login .round').outerHTML = modeButton(theme)
    } else {
      const top = root.querySelector('.scroll')?.scrollTop || 0
      render()
      root.querySelector('.scroll').scrollTop = top
    }
    return
  }
  if (!data) return
  if (a === 'install' && (data.canShareApp || data.ownerPilot)) {
    return popup(
      'Share Degen Ops',
      '<p>Everyone signs in with their existing Team login. Their schedule, requests and access carry over. Each phone chooses whether to receive notifications.</p>' +
        (data.canShareApp
          ? '<p>' +
            esc(installLink) +
            '</p>' +
            btn('share-install', 'Share install link', 'primary') +
            btn('copy-install', 'Copy link', 'secondary')
          : '<p>Sharing is off during the private pilot. Only your account has phone access.</p>'),
    )
  }
  if (a === 'copy-install' && data.canShareApp) {
    try {
      await navigator.clipboard.writeText(installLink)
    } catch {
      throw Error('Could not copy the link. Use Share install link.')
    }
    sheet.close()
    return toast('Install link copied')
  }
  if (a === 'share-install' && data.canShareApp) {
    try {
      await shareInstall()
    } catch (err) {
      if (err.name !== 'AbortError' && !/cancel/i.test(err.message))
        throw Error('Could not open sharing. Try Copy link.')
    }
    return
  }
  if (a === 'accounts' && (data.ownerPilot || data.testRole)) {
    const { accounts } = await call('pilot/accounts', {})
    return popup(
      'Test accounts',
      '<p>Use sample data to test requests, approvals and deliveries across roles. Website tools are listed for permission checks only. No employees are contacted.</p>' +
        '<section>' +
        accounts
          .map(({ role, username }) =>
            line(
              'switch:' + role,
              role === 'admin' ? 'lock' : role === 'manager' ? 'users' : 'user',
              role[0].toUpperCase() + role.slice(1),
              username,
              data.testRole === role ? icon('check') : '',
            ),
          )
          .join('') +
        '</section>' +
        (data.testRole ? btn('switch:live', 'Return to my real account', 'primary') : ''),
    )
  }
  if (
    a === 'switch' &&
    (data.ownerPilot || data.testRole) &&
    ['live', 'employee', 'manager', 'admin'].includes(k)
  ) {
    if (refreshing) throw Error('Refresh in progress. Try again.')
    sheet.close()
    sheet.replaceChildren()
    review = null
    return load(k === 'live' ? '' : k)
  }
  if (a === 'account') {
    const profile = data.tools.findIndex((t) => t.href === '/team/profile')
    return popup(
      data.name,
      '<p>' +
        esc(data.role) +
        '</p><section>' +
        (profile >= 0 ? line('tool:' + profile, 'user', 'Profile') : '') +
        settingsRows() +
        '</section>',
    )
  }
  if (a === 'design')
    return popup(
      'Appearance',
      designs
        .map(([id, t, s]) =>
          line('theme:' + id, id === 'b' ? 'moon' : 'sun', t, s, id === theme ? icon('check') : ''),
        )
        .join(''),
    )
  if (a === 'day' || a === 'all') {
    page = 'schedule'
    tabDay = k || ''
    render()
    return
  }
  if (a === 'shift') {
    const s = data.shifts[k]
    if (s.uncertain)
      return popup(
        s.area,
        '<p>' +
          date(s.day) +
          '</p><h2>' +
          esc(s.label) +
          '</h2><p>Check the full schedule or ask your manager to confirm the time. No reminder is set for this entry.</p>' +
          portal('/team/schedule', 'Full team schedule'),
      )
    return popup(
      s.area,
      `<p>${date(s.day, { weekday: 'long', day: 'numeric', month: 'long' })}</p><h2>${time(s.start)} – ${time(s.end)}${s.start >= s.end ? ' next day' : ''}</h2><p>Store local time</p>` +
        (can('timeoff') && s.day >= data.today
          ? btn('timeoff:' + s.day, 'Request time off', 'secondary')
          : ''),
    )
  }
  if (a === 'note') {
    const n = data.inbox[k]
    if (!__DEMO__ && n.unread) await workCall('read', { key: n.key, kind: n.kind })
    n.unread = false
    render()
    return popup(
      n.title,
      `<p>${esc(n.snippet)}</p>` +
        (allow(n.page)
          ? btn(n.page, 'Open ' + n.page + ' ' + icon('go'), 'primary')
          : portal(n.href || '/team/inbox')),
    )
  }
  if (a === 'queue') return openQueue(data.queue[k])
  if (a === 'review' && review) {
    const row = review.rows[k]
    return popup(
      row.name,
      `<h2>${esc(row.title)}</h2><p>${esc(row.detail)}</p>` +
        (row.urgency ? `<p>Urgency · ${esc(row.urgency)}</p>` : '') +
        (review.decide
          ? btn('approve:' + k, 'Approve', 'primary') + btn('deny:' + k, 'Deny', 'secondary')
          : '') +
        portal(review.item.href, 'Full queue'),
    )
  }
  if (a === 'approve' || a === 'deny') return chooseDecision(k, a)
  if (a === 'tool') {
    const item = data.tools[k]
    if (data.testRole)
      return popup(
        item.label,
        '<p>This tool is available to this role in the app. Return to your real account to use live website tools.</p>' +
          btn('accounts', 'Switch account', 'secondary'),
      )
    if (!__DEMO__) return openTool(item.href)
    if (__DEMO__)
      return popup(
        item.label || item.title,
        `<p>${esc(item.detail || 'This tool uses the existing Ops website and its permissions.')}</p><p>This preview stays offline. Website actions are unavailable here.</p>`,
      )
  }
  if (a === 'read-all') {
    return save('read-all', {}, () => data.inbox.forEach((item) => (item.unread = false)))
  }
  if (a === 'request') {
    const item = data.requests[k]
    const extra = item.kind === 'timeoff' ? item.values?.reason : item.values?.description
    return popup(
      item.title,
      `<p>${esc(item.detail)} · ${esc(item.status)}</p>` +
        (extra && extra !== item.detail ? `<p>${esc(extra)}</p>` : '') +
        (item.notes ? `<p>Manager note · ${esc(item.notes)}</p>` : '') +
        (can(item.kind) && item.status === 'submitted'
          ? btn('edit:' + k, 'Edit request', 'primary') + btn('cancel:' + k, 'Cancel request', 'secondary')
          : ''),
    )
  }
  if (a === 'cancel') {
    const item = data.requests[k]
    return popup(
      'Cancel request?',
      `<p>${esc(item.title)} · ${esc(item.detail)}</p><p>${data.testRole ? 'Only the test team will change.' : 'Your manager will be notified.'}</p>` +
        btn('withdraw:' + k, 'Yes, cancel request', 'primary') +
        btn('close', 'Keep request', 'secondary'),
    )
  }
  if (a === 'withdraw') {
    const item = data.requests[k]
    if (item.status === 'submitted' && can(item.kind))
      await save(item.kind + '/' + item.id + '/cancel', {}, () => {
        item.status = 'cancelled'
      })
    return
  }
  if (a === 'timeoff' || a === 'supply' || a === 'edit') {
    const item = a === 'edit' ? data.requests[k] : null
    const kind = item?.kind || a
    if (!can(kind) || (item && item.status !== 'submitted')) return
    const first = item?.values?.start_date || k || data.today
    const dateInput = `type="date" required min="${data.today}"`
    popup(
      item ? 'Edit request' : kind === 'timeoff' ? 'Request time off' : 'Request supplies',
      kind === 'timeoff'
        ? field('start_date', 'First day', dateInput) +
            field('end_date', 'Last day', dateInput) +
            '<label>Reason (optional)<textarea name="reason" maxlength="2000" rows="3"></textarea></label>'
        : field('title', 'Item', 'required maxlength="200"') +
            '<label>Details<textarea name="description" maxlength="4000" rows="3"></textarea></label>' +
            '<label>Urgency<select name="urgency"><option>normal</option><option>low</option><option>high</option></select></label>',
      kind,
      item ? 'Save changes' : '',
    )
    const form = sheet.querySelector('form')
    if (item) form.dataset.edit = k
    for (const [name, value] of Object.entries(item?.values || { start_date: first, end_date: first })) {
      if (form.elements[name]) form.elements[name].value = value
    }
    return
  }
  if (a === 'add') return shipmentForm()
  if (a === 'shipment') {
    const s = data.shipments[k]
    if (can('shipments') && s.status === 'expected') return shipmentForm(s)
    return popup(s.title, `<p>${date(s.day)} · ${esc(s.status)}</p><p>${esc(s.detail)}</p>`)
  }
  if (a === 'pilot' && data.ownerPilot) return pilotPanel(k)
  if (data.testRole && ['prefs', 'push'].includes(a)) return
  if (a === 'prefs' && !__DEMO__ && !data.pushReady)
    return popup(
      'Phone notifications',
      '<p>Phone delivery is unavailable. Updates are still available in your inbox.</p>',
    )
  if (a === 'prefs') {
    permission = await phonePermission()
    const blocked = permission === 'denied'
    const status = blocked
      ? 'Blocked in phone settings. Allow notifications for Degen Ops there, then return here.'
      : permission === 'unknown'
        ? 'Could not read notification permission. Check phone settings.'
        : data.push && permission === 'granted'
          ? 'Notifications enabled on this device.'
          : needsRenewal()
            ? data.pushIssue || 'Your phone registration needs to be renewed. Enable alerts again.'
            : 'Shift reminders, schedule changes, clock-out checks, requests and deliveries.'
    return popup(
      'Phone notifications',
      '<p>' +
        esc(status) +
        '</p>' +
        (__DEMO__ ? '<p>This switch only changes the preview.</p>' : '') +
        (blocked || permission === 'unknown' ? btn('prefs', 'Check again', 'secondary') : '') +
        (data.push || !blocked
          ? btn('push', data.push ? 'Turn off on this device' : 'Enable on this device', 'primary')
          : ''),
    )
  }
  if (a === 'push') {
    if (!__DEMO__ && !data.pushReady) return
    sheet.close()
    if (__DEMO__) {
      data.push = !data.push
      return toast(data.push ? 'Preview alerts on' : 'Preview alerts off')
    }
    if (data.push) {
      tokenUser = null
      await call('device', { enable: false, installation: installation() })
      forgetPhone()
      await unregister().catch(() => toast('Delivery stopped. Check phone settings.'))
      await load()
    } else {
      tokenUser = data.user
      await register(true)
    }
    return
  }
  if (a === 'logout') return showLogin()
  if (allow(a)) goto(a)
}
async function submit(form) {
  const f = new FormData(form),
    kind = form.dataset.form,
    body = Object.fromEntries(f)
  if (kind === 'login') {
    const { signed } = await call('session')
    if (signed) throw Error('A session already exists. Refresh or sign out before changing accounts.')
    await call('login', { ...body, installation: installation() })
    return load()
  }
  if (kind === 'decision') {
    const { index, decision } = form.dataset
    const { rows, item } = review
    const row = rows[index]
    await save(
      'queue/' + item.kind + '/' + row.id,
      { decision, version: row.version, notes: body.notes || '' },
      () => __DEMO__ && decideSample(role, item, row, decision, body.notes || ''),
    )
    review = null
    return toast(decision === 'approve' ? 'Approved' : 'Denied')
  }
  if (kind === 'shipment') {
    body.people = f.getAll('people').map(Number)
    body.id = Number(body.id)
    body.version = Number(body.version)
    if (!body.id && !body.people.length) throw Error('Choose at least one recipient.')
    await save('shipment', body, () => {
      if (body.id) {
        const row = data.shipments.find((s) => s.id === body.id)
        Object.assign(row, body, { people: row.people || [1] })
        if (__DEMO__) deliverySample(row)
      } else {
        data.shipments.unshift({ ...body, status: 'expected', version: 1, id: data.shipments.length + 1 })
        if (__DEMO__) deliverySample(data.shipments[0])
      }
    })
    if (data) goto('shipments')
  } else {
    if (kind === 'timeoff' && body.start_date > body.end_date)
      throw Error('Choose an end date on or after the start.')
    const item = data.requests[form.dataset.edit]
    await save(item ? kind + '/' + item.id + '/edit' : kind, body, () => {
      const update = {
        kind,
        values: body,
        title: body.title || 'Time off',
        detail: kind === 'supply' ? body.description : date(body.start_date) + ' – ' + date(body.end_date),
        status: 'submitted',
      }
      if (item) Object.assign(item, update)
      else data.requests.unshift({ ...update, id: data.requests.length + 1 })
    })
    if (data) goto('requests')
  }
  if (data) toast(__DEMO__ ? 'Saved in preview' : 'Saved')
}
async function guard(run, form) {
  if (working) return
  working = true
  const button = form?.querySelector('button.primary')
  if (button) button.disabled = true
  try {
    await run()
  } catch (e) {
    if (e.renewPhone) {
      sheet.close()
      await load()
      if (!retrying && data && !data.testRole) await action('prefs')
      return
    }
    if (e.message === 'Sign in again.') {
      sheet.close()
      await load()
      toast('Check the status before retrying.')
    } else if (form?.querySelector('.error')) form.querySelector('.error').textContent = e.message
    else {
      sheet.close()
      toast(e.message)
    }
  } finally {
    working = false
    if (button) button.disabled = false
  }
}
document.addEventListener('click', (e) => {
  const b = e.target.closest('button[data-do]')
  if (!b) return
  const area = b.closest('article')
  if (area?.dataset.theme) theme = area.dataset.theme
  guard(() => action(b.dataset.do))
})
document.addEventListener('submit', (e) => {
  e.preventDefault()
  guard(() => submit(e.target), e.target)
})
document.addEventListener('change', (e) => {
  if (__DEMO__ && e.target.id === 'role') {
    role = e.target.value
    data = fixture(role)
    goto('home')
  }
})
document.addEventListener('input', (e) => {
  if (e.target.id === 'find' && data) $('tool-list').innerHTML = toolList(e.target.value)
})
function setAppearance() {
  const dark = theme === 'b'
  document.documentElement.dataset.mode = theme
  document.querySelector('meta[name=theme-color]').content = dark ? '#121416' : '#f4f7fe'
  if (Capacitor.isNativePlatform())
    SystemBars.setStyle({ style: dark ? SystemBarsStyle.Dark : SystemBarsStyle.Light }).catch(() =>
      toast('Could not update system bar colors.'),
    )
}
setAppearance()
view.addEventListener('change', render)
if (__DEMO__) render()
else {
  root.innerHTML = '<article class="' + theme + '"><div class="login">Opening Degen Ops…</div></article>'
  listen({
    fail: toast,
    open: (p, receipt) => {
      pendingReceipt = /^[a-f0-9]{32}$/.test(receipt || '') ? receipt : ''
      confirmedPage = ''
      pending = ['schedule', 'hours', 'requests', 'shipments'].includes(p) ? p : 'inbox'
      if (toolOpen) return noteTap()
      if (desiredRole || data?.testRole)
        return toast('Return to your real account to open this notification.')
      sheet.close()
      load()
    },
    back: () => (sheet.open ? sheet.close() : data && goto('home')),
    resume: () => {
      if (!data || working || toolOpen || retrying) return
      lastRegistration = ''
      if (!sheet.open) load()
      else if (
        sheet.querySelector('[data-do="push"],[data-do="prefs"]') &&
        !data.testRole &&
        sheet.querySelector('h2')?.textContent === 'Phone notifications'
      ) {
        sheet.close()
        load().then(() => {
          if (data && !retrying && !sheet.open) action('prefs')
        })
      }
    },
    registered: async (token, platform) => {
      if (signingOut || !tokenUser || data?.user !== tokenUser) return
      const generation = sessionGeneration
      const first = !data.push
      lastRegistration = tokenUser
      localStorage.setItem('ops.alertOwner', String(data.user))
      await call('device', { enable: true, platform, token, installation: installation() })
      if (generation !== sessionGeneration) return
      await load()
      if (first) toast('Phone notifications enabled')
    },
  }).catch(() => toast('Notifications unavailable'))
  load()
}

async function confirmOpened(retry = false) {
  if (
    signingOut ||
    !pendingReceipt ||
    pending ||
    toolOpen ||
    !confirmedPage ||
    (!retry && (page !== confirmedPage || sheet.open))
  )
    return
  if (!data.ownerPilot || !data.push) {
    pendingReceipt = ''
    return
  }
  const receipt = pendingReceipt
  try {
    await call('pilot/opened', { receipt })
    if (pendingReceipt === receipt) pendingReceipt = ''
    toast('Test opened on this phone')
  } catch (e) {
    if (e.message === 'Test is no longer available.') {
      pendingReceipt = ''
      return
    }
    toast('Could not confirm the tap. Refresh test results to retry.')
  }
}

async function pilotPanel(kind) {
  permission = await phonePermission()
  if (!data.push || !data.pushReady || permission !== 'granted') return action('prefs')
  const choices = [
    ['pilot_upcoming', 'calendar', 'Upcoming shift'],
    ['pilot_change', 'change', 'Shift change'],
    ['pilot_clock', 'clock', 'Missed clock-out'],
    ['pilot_shipment', 'truck', 'Incoming shipment'],
  ]
  if (kind) {
    if (!choices.some(([id]) => id === kind)) return
    await call('pilot/test', { kind })
  }
  await confirmOpened(true)
  const { platform, tests } = await call('pilot/status')
  const provider = platform === 'ios' ? 'Apple' : 'Google'
  const states = {
    pending: 'Queued',
    accepted: 'Accepted by ' + provider,
    opened: 'Opened on this phone',
    retired: 'Enable notifications again',
    skipped: 'Skipped',
    failed: 'Failed',
    expired: 'Expired',
  }
  popup(
    'Test notifications',
    '<p>Choose one alert, then lock your phone for up to a minute. Tap the alert to confirm it arrived. Only this device receives the test.</p>' +
      '<section>' +
      choices
        .map(([id, symbol, label]) => line('pilot:' + id, symbol, label, '', icon('send', 17)))
        .join('') +
      '</section>' +
      heading('Recent tests', btn('pilot', icon('refresh', 17), 'round', 'Refresh test results')) +
      (tests.length
        ? '<section aria-live="polite">' +
          tests
            .map(
              (t) =>
                `<div class="line"><span class="tile">${icon(t.state === 'opened' ? 'check' : 'bell', 19)}</span><span class="grow"><b>${esc(t.label)}</b><small>${esc(t.state === 'pending' && t.attempts ? 'Retry scheduled' : states[t.state] || 'Unknown')} · ${esc(new Date(t.queued).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }))}${t.reason ? ' · ' + esc(t.reason) : ''}</small></span></div>`,
            )
            .join('') +
          '</section>'
        : empty('No tests sent yet.')) +
      '<p>Acceptance means ' +
      provider +
      ' received the request. Open the notification to verify delivery.</p>',
  )
}
