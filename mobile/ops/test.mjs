import assert from 'node:assert/strict'
import { chromium } from 'playwright'
import { pathToFileURL } from 'node:url'
const errors = []
const browser = await chromium.launch({ channel: process.env.OPS_BROWSER || 'msedge' })
try {
  const p = await browser.newPage({ viewport: { width: 1320, height: 978 } })
  p.setDefaultTimeout(4000)
  p.on('pageerror', (e) => errors.push(e.message))
  p.on('request', (r) => {
    if (/^https?:/.test(r.url())) errors.push(r.url())
  })
  await p.goto(pathToFileURL('dist/index.html').href)
  await p.evaluate(() => document.fonts.ready)
  assert.equal(await p.locator('article').count(), 1)
  const appearance = () => p.locator('article').getAttribute('data-theme')
  assert.equal(await appearance(), 'b')
  await p.getByLabel('Switch to light mode').click()
  await p.reload()
  assert.equal(await appearance(), 'c')
  await p.getByLabel('Switch to dark mode').click()
  await p.reload()
  assert.equal(await appearance(), 'b')
  const click = (cmd) =>
    p
      .locator('[data-do="' + cmd + '"]')
      .first()
      .click()
  await click('account')
  await p.locator('dialog [data-do=design]').click()
  await p.locator('dialog').getByText('Horizon').waitFor()
  await p.locator('dialog [data-do="theme:b"]').click()
  await click('compare')
  await p.locator('.gallery').screenshot({ path: 'dist/modes.png' })
  await click('inbox')
  await click('note:0')
  await p.locator('dialog [data-do=schedule]').click()
  assert.equal(await p.locator('article').filter({ hasText: 'Packing' }).count(), 2)
  await p.locator('.choices [data-do="theme:b"]').click()
  for (const size of [320, 375, 390, 430, 768, 1030]) {
    await p.setViewportSize({ width: size, height: 840 })
    for (const d of ['b', 'c']) {
      if ((await appearance()) !== d) await p.locator('header [data-do="theme:' + d + '"]').click()
      for (const tab of ['home', 'schedule', 'hours', 'requests', 'more', 'inbox']) {
        await click(tab)
        assert.equal(await p.locator('article').count(), 1)
        if (tab === 'more') {
          assert.doesNotMatch(await p.locator('#tool-list').innerText(), /inventory|stock|buylist|degen eye|scanner/i)
        }
        assert.ok(
          await p.evaluate(() =>
            [...document.querySelectorAll('article,.scroll,nav,.line,.studio,body,.hero')].every(
              (el) => el.scrollWidth <= el.clientWidth + 1,
            ),
          ),
          size + ' ' + d + ' ' + tab,
        )
      }
    }
  }
  await click('requests')
  await click('timeoff')
  await p.locator('dialog [name=end_date]').fill('2027-01-07')
  await p.locator('dialog .primary').click()
  await p.getByText('Jan 6 – Jan 7').waitFor()
  await click('supply')
  await p.locator('[name=title]').fill('Test sleeves')
  await p.locator('dialog .primary').click()
  await p.getByText('Test sleeves').waitFor()
  await click('more')
  await click('shipments')
  assert.equal(await p.locator('[data-do=add]').count(), 0)
  await p.selectOption('#role', 'Manager')
  await click('queue:0')
  await click('review:0')
  await click('approve:0')
  await p.fill('dialog [name=notes]', 'Covered')
  await p.click('dialog .primary')
  await click('add')
  await p.locator('[name=title]').fill('Sleeves for show')
  await p.locator('[name=people]').first().check()
  await p.locator('dialog .primary').click()
  await p.getByText('Sleeves for show').waitFor()
  await click('shipment:0')
  await p.selectOption('[name=status]', 'arrived')
  await p.locator('dialog .primary').click()
  await p.getByText('Jan 6 · arrived').waitFor()
  await p.selectOption('#role', 'Admin')
  await click('more')
  await p.getByText('Permissions').waitFor()
  await p.fill('#find', 'pay')
  assert.equal(await p.locator('#tool-list .line').count(), 1)
  await p.getByText('Payroll', { exact: true }).waitFor()
  await p.fill('#find', 'xyznotfound')
  await p.getByText('No matching tools.').waitFor()
  await p.selectOption('#role', 'Employee')
  await click('more')
  assert.equal(await p.getByText('Permissions').count(), 0)
  await click('shipments')
  await p.getByText('Sleeves for show').waitFor()
  await click('requests')
  await click('request:1')
  await p.locator('dialog').getByText('Manager note · Covered').waitFor()
  await click('close')
  await click('request:0')
  await click('edit:0')
  await p.fill('dialog [name=title]', 'New sleeves')
  await p.click('dialog .primary')
  await p.getByText('New sleeves').waitFor()
  await click('request:0')
  await click('cancel:0')
  await click('withdraw:0')
  await p.locator('article').getByText('cancelled').waitFor()
  assert.deepEqual(errors, [])
  console.log(
    'Passed offline UI checks for 2 themes, saved appearance, tool search, 6 widths, 6 screens, role changes, inbox, requests and delivery workflows.',
  )
} finally {
  await browser.close()
}
