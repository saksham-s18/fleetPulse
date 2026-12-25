import { expect, signIn, test } from './support'

test('follows moving vehicles and tells old positions from current ones', async ({ page }) => {
  await signIn(page, 'dispatcher', '/map')
  const list = page.getByRole('list', { name: /vehicles$/ })
  await expect(list.getByText('Live').first()).toBeVisible()
  // 4106 has been silent for hours.
  await expect(list.getByText('Offline').first()).toBeVisible()
  await expect(list.getByText('Has not reported yet').first()).toBeVisible()

  // A marker keeps the focus while new positions replace it, and opens with the keyboard.
  const marker = page.getByRole('button', { name: /^H-NL 150, Live/ })
  await marker.focus()
  const answers = () => page.waitForResponse(/\/api\/v1\/locations/)
  await answers()
  await answers()
  await expect(marker).toBeFocused()
  await page.keyboard.press('Enter')
  await expect(page.getByRole('region', { name: 'Vehicles' })).toContainText('H-NL 150')
  await page
    .getByRole('button', { name: /All vehicles|Back|Close/ })
    .first()
    .click()

  await list.getByRole('button', { name: /^B-NL 136/ }).click()
  const place = page.getByText(/^\d\d\.\d{3,}, \d+\.\d{3,}$/)
  await expect(place).toBeVisible()
  const before = await place.textContent()
  // It drives at 78 km/h and reports every 5 seconds; nobody touches the page.
  await expect(place).not.toHaveText(before ?? '', { timeout: 25_000 })
  await expect(page).toHaveURL(/vehicle=/)
  await page.reload()
  await expect(place).toBeVisible()
})

test('asks at a steady pace, and says when the answers stop', async ({ page, context }) => {
  let requests = 0
  await signIn(page, 'dispatcher', '/map')
  await expect(page.getByRole('list', { name: /vehicles$/ })).toBeVisible()
  page.on('request', (request) => {
    if (request.url().includes('/api/v1/locations')) requests += 1
  })
  await page.waitForTimeout(11_000)
  expect(requests).toBeGreaterThanOrEqual(1)
  expect(requests).toBeLessThanOrEqual(3)

  await context.route('**/api/v1/locations**', (route) => route.abort())
  await expect(page.getByText(/Not updating\. This is from/)).toBeVisible({ timeout: 25_000 })
  await context.unroute('**/api/v1/locations**')
  await page.getByRole('button', { name: 'Try again' }).click()
  await expect(page.getByText(/Not updating/)).toBeHidden()
})

test('filters the vehicles, and the address keeps the filters', async ({ page }) => {
  await signIn(page, 'analyst', '/map')
  await page.getByLabel('Signal', { exact: true }).selectOption('No position')
  const list = page.getByRole('list', { name: /vehicles$/ })
  await expect(list.getByText('Live', { exact: true })).toHaveCount(0)
  await expect(page).toHaveURL(/freshness=none/)
  await page.getByLabel('Registration').fill('ZZZ')
  await expect(page.getByText('No vehicle matches')).toBeVisible()
  await page.getByRole('button', { name: 'Clear filters' }).click()
  await expect(list.getByText('Live', { exact: true }).first()).toBeVisible()
})
