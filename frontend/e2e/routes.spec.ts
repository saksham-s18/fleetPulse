import { expect, heading, signIn, test, unique } from './support'

test('plans a route on the map and gives it to a shipment', async ({ page }) => {
  const name = unique('Tour ')
  await signIn(page, 'manager', '/routes')
  await page.getByRole('link', { name: 'Plan a route' }).click()
  await expect(heading(page, 'Plan a route')).toBeVisible()
  await page.getByLabel('Name', { exact: true }).fill(name)
  const map = page.getByRole('region', { name: 'Map to plan on' })
  const box = await map.boundingBox()
  if (!box) throw new Error('The map is not on the page')
  const press = (across: number, down: number) =>
    page.mouse.click(box.x + box.width * across, box.y + box.height * down)
  await press(0.75, 0.15)
  await press(0.9, 0.3)
  await press(0.8, 0.5)
  const stops = page.getByRole('list', { name: 'Stops' }).getByRole('listitem')
  await expect(stops).toHaveCount(3)
  await page.getByLabel('Stop 1: name').fill('Warehouse')
  await page.getByLabel('Stop 3: name').fill('Customer')
  await page.getByRole('button', { name: 'Move Stop 3 up' }).click()
  await expect(page.getByLabel('Stop 2: name')).toHaveValue('Customer')
  await expect(page.getByText(/Straight-line distance: \d/)).toBeVisible()
  await page.getByRole('button', { name: 'Create route' }).click()
  await expect(heading(page, name)).toBeVisible()
  await expect(page.getByText('Straight lines between the stops, not roads')).toBeVisible()

  await page.getByRole('link', { name: 'Edit stops' }).click()
  await page.getByRole('button', { name: 'Remove Stop 3' }).click()
  await page.getByRole('button', { name: 'Save as version 2' }).click()
  await expect(page.getByLabel('Version', { exact: true })).toHaveValue('2')
  await expect(page.getByRole('list', { name: 'Stops' }).getByRole('listitem')).toHaveCount(2)

  const reference = unique('E2E-R')
  await page.goto('/shipments')
  await page.getByRole('button', { name: 'Create shipment' }).click()
  const form = page.getByRole('dialog', { name: 'Create shipment' })
  await form.getByLabel('Reference').fill(reference)
  for (const [index, name] of ['Warehouse', 'Customer'].entries()) {
    await form.getByLabel('Name or address').nth(index).fill(name)
    await form
      .getByLabel('Latitude')
      .nth(index)
      .fill(String(53 + index))
    await form.getByLabel('Longitude').nth(index).fill('14')
  }
  await form.getByRole('button', { name: 'Create shipment' }).click()
  await expect(heading(page, reference)).toBeVisible()

  await page.goto(`/routes?q=${encodeURIComponent(name)}`)
  await page.getByRole('link', { name }).click()
  await page.getByRole('button', { name: 'Use for a shipment' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('searchbox').fill(reference)
  await dialog.getByRole('radio', { name: new RegExp(reference) }).check()
  await dialog.getByRole('button', { name: 'Use this route' }).click()
  await page
    .getByRole('row', { name: new RegExp(reference) })
    .getByRole('link')
    .first()
    .click()
  await expect(page.getByRole('link', { name: `${name}, version 2` })).toBeVisible()

  // A route with a history is kept.
  await page.getByRole('link', { name: `${name}, version 2` }).click()
  await page.getByRole('button', { name: 'Delete' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Delete route' }).click()
  await expect(page.getByRole('dialog').getByRole('alert')).toBeVisible()
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click()
  await page.getByRole('button', { name: 'Pause' }).click()
  await expect(page.getByRole('button', { name: 'Use for a shipment' })).toBeHidden()
})

test('compares the plan with the journey that was made', async ({ page }) => {
  await signIn(page, 'analyst', '/routes')
  await page.getByRole('link', { name: 'Hamburg to Hanover' }).click()
  await expect(page.getByText('Imported, used as it was given')).toBeVisible()
  // NL-2026-4102 left the road on its way and came back.
  await page
    .getByRole('row', { name: /NL-2026-4102/ })
    .getByRole('button')
    .click()
  await expect(page.getByText('Travelled by NL-2026-4102')).toBeVisible()
  await expect(page.getByRole('link', { name: 'Edit stops' })).toBeHidden()

  await page.goto('/alerts?type=ROUTE_DEVIATION&status=all')
  await expect(page.getByRole('row', { name: /NL-2026-4102/ }).first()).toBeVisible()
})
