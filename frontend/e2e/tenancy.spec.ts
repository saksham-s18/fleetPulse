import { asOwner, expect, heading, menu, signIn, test } from './support'

test('shows each organization only its own records', async ({ page }) => {
  await signIn(page, 'both', '/vehicles')
  await expect(heading(page, 'Choose an organization')).toBeVisible()
  await page.getByRole('button', { name: /Nordlicht Logistics/ }).click()

  const plates = page.getByRole('table', { name: 'Vehicles' }).getByRole('link')
  await expect(plates.first()).toBeVisible()
  // T- are the vehicles that other tests add to this organization meanwhile.
  for (const plate of await plates.allTextContents()) expect(plate).toMatch(/-NL |^T-/)
  await page.goto('/geofences')
  const area = await page.getByRole('link', { name: 'Depot Berlin' }).getAttribute('href')
  await page.goto('/shipments')
  const link = page.getByRole('link', { name: 'NL-2026-4101' })
  const address = await link.getAttribute('href')
  await expect(page.getByRole('button', { name: 'Create shipment' })).toBeVisible()

  await page.getByLabel('Organization').selectOption('Rhine Cargo')
  await expect(page.getByRole('link', { name: /RC-2026-/ }).first()).toBeVisible()
  await expect(page.getByText(/NL-2026-/)).toHaveCount(0)
  // An analyst here, though a dispatcher there.
  await expect(page.getByRole('button', { name: 'Create shipment' })).toBeHidden()

  // The address of a record of the other organization leads nowhere.
  await page.goto(address ?? '')
  await expect(page.getByText('NL-2026-4101')).toHaveCount(0)
  await expect(page.getByText(/not found|does not exist/i).first()).toBeVisible()

  await page.goto(area ?? '')
  await expect(page.getByText(/not found/i).first()).toBeVisible()
  await expect(page.getByText('Depot Berlin')).toHaveCount(0)

  // The choice belongs to the tab and survives a reload.
  await page.goto('/vehicles')
  await expect(plates.first()).toHaveText(/-RC /)
})

test('two tabs may show two organizations', async ({ page, context }) => {
  await signIn(page, 'both', '/vehicles')
  await page.getByRole('button', { name: /Nordlicht Logistics/ }).click()
  await expect(page.getByRole('link', { name: /-NL / }).first()).toBeVisible()

  const second = await context.newPage()
  await second.goto('/vehicles')
  await second.getByLabel('Organization').selectOption('Rhine Cargo')
  await expect(second.getByRole('link', { name: /-RC / }).first()).toBeVisible()

  await page.reload()
  await expect(page.getByRole('link', { name: /-NL / }).first()).toBeVisible()
  await expect(page.getByRole('link', { name: /-RC / })).toHaveCount(0)
})

test('ends access as soon as a membership ends', async ({ page, request }) => {
  await signIn(page, 'revoked', '/shipments')
  await expect(page.getByRole('button', { name: 'Create shipment' })).toBeVisible()

  // Meanwhile, the owner takes the membership away.
  const owner = await asOwner(request)
  const { items } = await owner.get<{ items: { id: string; email: string }[] }>(
    '/members?page_size=100',
  )
  const membership = items.find((item) => item.email === 'revoked@example.test')?.id ?? ''
  await owner.post(`/members/${membership}/deactivate`)
  try {
    await page.getByLabel('Status').selectOption('Created')
    await expect(heading(page, 'You do not belong to an organization')).toBeVisible()
    await expect(menu(page)).toBeHidden()
    await expect(page.getByText(/NL-2026-/)).toHaveCount(0)
  } finally {
    await owner.post(`/members/${membership}/activate`)
  }
})

test('welcomes an empty organization without inventing figures', async ({ page }) => {
  await signIn(page, 'fresh')
  await expect(page.getByText('Nothing needs attention')).toBeVisible()
  await expect(page.getByText('Not enough data').first()).toBeVisible()
  await expect(page.getByText('No vehicles yet.')).toBeVisible()
  for (const [path, text] of [
    ['/map', 'No vehicles yet'],
    ['/shipments', 'No shipments yet'],
    ['/drivers', 'No drivers yet'],
    ['/devices', 'No devices yet'],
    ['/geofences', 'No geofences yet'],
    ['/routes', 'No routes yet'],
    ['/maintenance', 'Nothing is planned'],
    ['/notifications', 'No notifications yet'],
  ] as const) {
    await page.goto(path)
    await expect(page.getByText(text)).toBeVisible()
  }
})
