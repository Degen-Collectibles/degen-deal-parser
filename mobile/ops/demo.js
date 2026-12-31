function sample(role) {
  const lead = role !== 'Employee',
    admin = role === 'Admin'
  return {
    name: lead ? (admin ? 'Morgan Lee' : 'Alex Kim') : 'Jamie Park',
    role,
    today: '2027-01-06',
    now: '2027-01-06T09:10:00-08:00',
    pages: ['home', 'schedule', 'hours', 'requests', 'more', 'inbox', 'shipments'],
    actions: ['timeoff', 'supply', ...(lead ? ['shipments'] : [])],
    shifts: [
      ['2027-01-06', '10:00', '18:00', 'Storefront'],
      ['2027-01-07', '12:00', '20:00', 'Packing'],
      ['2027-01-09', '11:00', '17:00', 'Storefront'],
      ['2027-01-11', '10:00', '18:00', 'Storefront'],
      ['2027-01-12', '14:00', '18:00', 'Packing'],
    ].map(([day, start, end, area]) => ({
      day,
      start,
      end,
      area,
      at: day + 'T' + start + ':00-08:00',
      until: day + 'T' + end + ':00-08:00',
    })),
    clock: 'Off the clock',
    hours: [
      { day: '2027-01-04', seconds: 27000 },
      { day: '2027-01-05', seconds: 28800 },
    ],
    inbox: [
      {
        title: 'Thursday shift changed',
        snippet: 'Packing now runs from noon to 8 PM.',
        when_label: '8:42 AM',
        unread: true,
        page: 'schedule',
      },
      {
        title: 'Delivery expected today',
        snippet: 'Two cases of card supplies are due at the store.',
        when_label: '8:10 AM',
        unread: true,
        page: 'shipments',
      },
      {
        title: 'Time off approved',
        snippet: 'Your request for Jan 18 was approved.',
        when_label: 'Yesterday',
        page: 'requests',
      },
      {
        title: 'Clock-out reminder',
        snippet: 'Your timer was still running after your shift. Check Clockify on the shop iPad.',
        when_label: 'Mon',
        page: 'hours',
      },
    ],
    requests: [
      { id: 1, kind: 'timeoff', title: 'Time off', detail: 'Jan 18', status: 'approved' },
      {
        id: 2,
        kind: 'supply',
        title: 'Penny sleeves',
        detail: 'Two packs',
        status: 'submitted',
        values: { title: 'Penny sleeves', description: 'Two packs', urgency: 'normal' },
      },
    ],
    shipments: [
      {
        id: 1,
        title: 'Card supplies',
        day: '2027-01-06',
        detail: '2 cases Â· Front desk',
        status: 'expected',
        version: 1,
      },
    ],
    people: lead
      ? [
          { id: 1, name: 'Jamie Park' },
          { id: 2, name: 'Alex Kim' },
        ]
      : [],
    queue: [],
    tools: [
      ['Live Stream', 'play'],
      ['Live Hits', 'play'],
      ['Surprise set prices', 'list'],
      ['New live hit', 'plus'],
      ...(lead
        ? [
            ['Team schedule', 'calendar'],
            ['Shift Tracker', 'clock'],
            ['Team requests', 'requests'],
            ['Employees', 'users'],
          ]
        : []),
      ...(admin
        ? [
            ['Permissions', 'lock'],
            ['Payroll', 'wallet'],
            ['Financial reports', 'chart'],
            ['Admin dashboard', 'grid'],
          ]
        : []),
      ['Policies', 'file'],
      ['Profile', 'user'],
      ['Help', 'help'],
    ].map(([label, icon]) => ({
      label,
      icon,
      group: ['Help', 'Profile', 'Policies'].includes(label)
        ? 'My team'
        : ['Live Stream', 'Live Hits', 'Surprise set prices', 'New live hit'].includes(label)
          ? 'Operations'
          : 'Team admin',
    })),
  }
}

const samples = {}
export function fixture(role = 'Employee') {
  const employee = (samples.Employee ||= sample('Employee'))
  if (role === 'Employee') return employee
  const lead = (samples[role] ||= sample(role))
  lead.queue = ['timeoff', 'supply']
    .map((kind) => {
      const rows = employee.requests.filter((row) => row.kind === kind && row.status === 'submitted')
      return {
        kind,
        title: kind === 'supply' ? 'Supplies' : 'Time off',
        detail: rows.length + ' pending',
        rows,
      }
    })
    .filter((item) => item.rows.length)
  return lead
}

export function reviewSample(item) {
  return {
    decide: true,
    rows: item.rows.map((row) => ({
      id: row.id,
      name: 'Jamie Park',
      title: row.title,
      detail: row.detail + (row.values.reason ? ' Â· ' + row.values.reason : ''),
      urgency: row.values.urgency,
    })),
  }
}

export function decideSample(role, item, row, decision, notes) {
  const entry = item.rows.find((r) => r.id === row.id)
  entry.status = decision === 'approve' ? 'approved' : 'denied'
  entry.notes = notes
  samples.Employee.inbox.unshift({
    title: entry.title + ' ' + entry.status,
    snippet: notes || entry.detail,
    when_label: 'Now',
    unread: true,
    page: 'requests',
  })
  fixture(role)
}

export function deliverySample(shipment) {
  if (!shipment.people?.includes(1)) return
  const employee = samples.Employee
  const row = employee.shipments.find((r) => r.id === shipment.id)
  if (row) Object.assign(row, shipment)
  else employee.shipments.unshift({ ...shipment })
  employee.inbox.unshift({
    title: 'Delivery ' + shipment.status,
    snippet: shipment.title + ' Â· ' + shipment.day,
    when_label: 'Now',
    unread: true,
    page: 'shipments',
  })
}

// Synthetic dates and values are tree-shaken out of the staff and test builds.
export function sampleView(host, page) {
  const today = '2027-01-06'
  const day = (i) => new Date(Date.parse(today + 'T12:00Z') + i * 86400000).toISOString().slice(0, 10)
  if (page === 'team-day') {
    const days = Array.from({ length: 7 }, (_, i) => day(i - 2))
    const rows = days.flatMap((d, i) =>
      [
        ['Jamie Park', 'Storefront', 9, 13],
        ['Alex Kim', 'Packing', 12, 17],
        ['Morgan Lee', 'Stream', 15, 19],
      ]
        .slice(0, [1, 2, 3, 2, 1, 2, 0][i])
        .map(([name, area, a, b]) => ({
          name,
          area,
          day: d,
          label: a + ':00 – ' + b + ':00',
          slots: [[a * 60, b * 60]],
        })),
    )
    window.opsWork.calendar(host, {
      days,
      today,
      rows,
      closed: [],
      preview: true,
      now: { day: today, minute: 652 },
    })
  } else {
    const dates = Array.from({ length: 90 }, (_, i) => day(i - 89))
    const channels = [
      ['TikTok Shop', [1180, 1520, 1930, 1760, 2350, 2150, 3310]],
      ['Shopify', [800, 910, 760, 980, 1140, 820, 1070]],
      ['Discord', [520, 870, 300, 490, 760, 890, 350]],
    ].map(([label, last]) => [
      label,
      0,
      dates,
      [
        ...dates.slice(0, 83).map((_, i) => Math.round(last[i % 7] * (0.71 + 0.16 * Math.cos(i + 2)))),
        ...last,
      ],
    ])
    window.opsWork.report(host, { channels, start: day(-6), end: today, today, preview: true })
  }
}
