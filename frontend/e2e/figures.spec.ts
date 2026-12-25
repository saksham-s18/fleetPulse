import { readFile } from 'node:fs/promises'
import { expect, signIn, test, unique } from './support'

test('analytics follow the period, and the CSV has the same rows', async ({ page }) => {
  await signIn(page, 'analyst', '/analytics/fleet')
  const trips = page.locator('.figure', { hasText: 'Trips' }).first()
  await expect(trips).toBeVisible()
  const month = await trips.textContent()
  await page.getByLabel('Period', { exact: true }).selectOption('Last 7 days')
  await expect(trips).not.toHaveText(month ?? '')
  await expect(page).toHaveURL(/days=7/)

  const total = Number(
    /of (\d+) vehicles|^(\d+) vehicles/
      .exec((await page.getByText(/\d+ vehicles$/).textContent()) ?? '')
      ?.slice(1)
      .find(Boolean),
  )
  const saved = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Fleet utilization as CSV' }).click()
  const file = await saved
  expect(file.suggestedFilename()).toMatch(/\.csv$/)
  const lines = (await readFile(await file.path(), 'utf8')).trim().split(/\r?\n/)
  expect(lines.length - 1).toBe(total)
  expect(lines.join('\n')).toContain('B-NL 171')

  for (const [tab, text] of [
    ['Shipments', 'How late'],
    ['Drivers', 'By driver'],
    ['Routes', 'By route'],
    ['Overview', 'Over time'],
  ] as const) {
    await page.getByRole('link', { name: tab, exact: true }).last().click()
    await expect(page.getByRole('heading', { name: text })).toBeVisible()
    await expect(page).toHaveURL(/days=7/)
  }
})

test('reports are scheduled, changed and removed, and files downloaded', async ({ page }) => {
  const name = unique('Fleet ')
  await signIn(page, 'manager', '/reports')
  await page.getByRole('button', { name: 'Schedule a report' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('Name', { exact: true }).fill(name)
  await dialog.getByLabel('Report', { exact: true }).selectOption('Fleet utilization')
  await dialog.getByLabel('How often').selectOption('Every day')
  const recipients = dialog.getByRole('checkbox', { name: /@example\.test/ })
  await recipients.first().check()
  await dialog.getByRole('button', { name: /Schedule/ }).click()
  const row = page.getByRole('row', { name: new RegExp(name) })
  await expect(row).toContainText('Every day at 06:00')

  await row.getByRole('button', { name: /Switch off/ }).click()
  await expect(row.getByRole('button', { name: /Switch on/ })).toBeVisible()
  await row.getByRole('button', { name: /Delete/ }).click()
  await page
    .getByRole('dialog')
    .getByRole('button', { name: /Delete/ })
    .click()
  await expect(row).toHaveCount(0)

  await page.getByRole('link', { name: 'Files', exact: true }).click()
  const saved = page.waitForEvent('download')
  await page
    .getByRole('row', { name: /Delays.*Ready/ })
    .getByRole('button', { name: /Download/ })
    .click()
  expect((await saved).suggestedFilename()).toMatch(/\.csv$/)
})

test('notifications are read, counted and chosen', async ({ page }) => {
  await signIn(page, 'owner', '/notifications')
  const count = page.getByRole('link', { name: /^Notifications.*unread/ }).first()
  const title = /Weekly delays/
  const item = page.getByRole('listitem').filter({ hasText: title })
  await expect(item.first()).toBeVisible()
  // Another run may have left it read.
  const unread = item.getByRole('button', { name: /Mark as unread/ })
  if (await unread.isVisible()) await unread.click()
  await expect(count).toBeVisible()

  await item.getByRole('button', { name: /Mark as read/ }).click()
  await expect(count).toBeHidden()
  await page.getByLabel('Show').selectOption('Unread')
  await expect(item).toHaveCount(0)
  await page.getByLabel('Show').selectOption('Read')
  await expect(item.first()).toBeVisible()

  await page.getByRole('link', { name: 'Preferences' }).click()
  const vehicles = page.getByLabel('Vehicles in the app')
  const chosen = (await vehicles.inputValue()) === 'critical' ? 'warning' : 'critical'
  await vehicles.selectOption(chosen)
  await page.getByRole('button', { name: 'Save preferences' }).click()
  await expect(page.getByText('Preferences saved')).toBeVisible()
  await page.reload()
  await expect(vehicles).toHaveValue(chosen)
})
