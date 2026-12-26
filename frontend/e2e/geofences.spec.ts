import type { Page } from '@playwright/test'
import { asOwner, expect, heading, signIn, test, unique } from './support'

/** Presses the map at a share of its size, away from vehicles and controls. */
async function press(page: Page, across: number, down: number) {
  const map = page.getByRole('region', { name: /^Map to/ })
  const box = await map.boundingBox()
  if (!box) throw new Error('The map is not on the page')
  await page.mouse.click(box.x + box.width * across, box.y + box.height * down)
}

async function drag(page: Page, name: string | RegExp, right: number, down: number) {
  const box = await page.getByRole('button', { name }).boundingBox()
  if (!box) throw new Error(`No point ${String(name)}`)
  const [x, y] = [box.x + box.width / 2, box.y + box.height / 2]
  await page.mouse.move(x, y)
  await page.mouse.down()
  await page.mouse.move(x + right / 2, y + down / 2, { steps: 4 })
  await page.mouse.move(x + right, y + down, { steps: 4 })
  await page.mouse.up()
}

test('draws an outline on the map, changes it, pauses and deletes it', async ({ page }) => {
  const name = unique('Yard ')
  await signIn(page, 'manager', '/geofences')
  await page.getByRole('link', { name: 'New geofence' }).click()
  await expect(heading(page, 'New geofence')).toBeVisible()
  await page.getByLabel('Name', { exact: true }).fill(name)
  await page.getByRole('radio', { name: 'Outline' }).check()
  await press(page, 0.7, 0.2)
  await press(page, 0.9, 0.2)
  await press(page, 0.8, 0.4)
  const corners = page.getByRole('list', { name: 'Corners' }).getByRole('listitem')
  await expect(corners).toHaveCount(3)

  // Pulling the point between two corners makes a fourth.
  await drag(page, 'Add a corner after corner 3', -60, 0)
  await expect(corners).toHaveCount(4)
  const latitude = page.getByLabel('Corner 4: latitude')
  const before = Number(await latitude.inputValue())
  await page.getByRole('button', { name: 'Corner 4', exact: true }).focus()
  await page.keyboard.press('ArrowUp')
  await expect.poll(async () => Number(await latitude.inputValue())).toBeGreaterThan(before)

  await page.getByRole('button', { name: 'Create geofence' }).click()
  await expect(heading(page, name)).toBeVisible()
  await expect(page.getByText('Outline with 4 corners')).toBeVisible()

  await page.getByRole('link', { name: 'Edit' }).click()
  await page.getByRole('radio', { name: 'Circle' }).check()
  await press(page, 0.5, 0.5)
  const radius = page.getByLabel('Radius in metres')
  await expect(radius).not.toHaveValue('')
  await drag(page, 'Radius of the circle', 40, 0)
  await radius.fill('750')
  await page.getByRole('button', { name: 'Save geofence' }).click()
  await expect(page.getByText('Circle, radius 750 m')).toBeVisible()

  await page.getByRole('button', { name: 'Pause' }).click()
  await expect(page.getByText('Paused', { exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Delete' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Delete geofence' }).click()
  await expect(heading(page, 'Geofences')).toBeVisible()
  await expect(page.getByRole('link', { name })).toHaveCount(0)
})

test('refuses an outline that crosses itself', async ({ page }) => {
  await signIn(page, 'manager', '/geofences/new')
  await page.getByLabel('Name', { exact: true }).fill(unique('Bow tie '))
  await page.getByRole('radio', { name: 'Outline' }).check()
  for (const [across, down] of [
    [0.7, 0.2],
    [0.9, 0.4],
    [0.9, 0.2],
    [0.7, 0.4],
  ] as const)
    await press(page, across, down)
  await page.getByRole('button', { name: 'Create geofence' }).click()
  await expect(page.getByRole('alert')).toBeVisible()
  await expect(heading(page, 'New geofence')).toBeVisible()
})

test('records a moving vehicle that leaves, once', async ({ page, request }) => {
  test.setTimeout(120_000)
  const owner = await asOwner(request)
  const name = unique('Gate ')
  await signIn(page, 'manager', '/geofences/new')
  await page.getByLabel('Name', { exact: true }).fill(name)
  await page.getByRole('checkbox', { name: 'When a vehicle leaves' }).check()
  // B-NL 136 drives at 78 km/h and reports every 5 seconds.
  const { latitude, longitude } = await owner.position('B-NL 136')
  await page.getByLabel('Latitude of the middle').fill(String(latitude))
  await page.getByLabel('Longitude of the middle').fill(String(longitude))
  await page.getByLabel('Radius in metres').fill('500')
  await page.getByRole('button', { name: 'Create geofence' }).click()
  await expect(heading(page, name)).toBeVisible()

  const history = page.getByRole('table', { name: 'Entries and exits' })
  const left = history.getByRole('row', { name: /Left/ })
  await expect(left).toContainText('B-NL 136', { timeout: 75_000 })
  // It goes on reporting from outside, which is not another crossing.
  await page.waitForTimeout(6_000)
  await page.reload()
  await expect(left).toHaveCount(1)
  await left.getByRole('button', { name: 'Left' }).click()
  await expect(page.getByRole('dialog')).toContainText(name)
})

test('keeps the history of the vehicles that passed before', async ({ page }) => {
  await signIn(page, 'analyst', '/geofences')
  await page.getByRole('link', { name: 'Depot Berlin' }).click()
  await expect(page.getByRole('row', { name: /Left/ }).first()).toBeVisible()
  await expect(page.getByRole('button', { name: 'Delete' })).toBeHidden()

  await page.goto('/map')
  await expect(page.getByLabel('Show geofences')).toBeChecked()
  const areas = page.getByRole('region', { name: 'Map of vehicle positions' }).locator('path')
  const shown = await areas.count()
  await page.getByLabel('Show geofences').uncheck()
  await expect.poll(() => areas.count()).toBeLessThan(shown)
})

test('tells the people in operations, with a way to the geofence', async ({ page }) => {
  await signIn(page, 'dispatcher', '/notifications?category=vehicle')
  const item = page.getByRole('listitem').filter({ hasText: 'entered Wittstock interchange' })
  await item.first().getByRole('link', { name: 'Geofence' }).click()
  await expect(heading(page, 'Wittstock interchange')).toBeVisible()
})
