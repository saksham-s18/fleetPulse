import { expect, heading, signIn, test, unique } from './support'

test('a dispatcher takes a shipment from its creation to its delivery', async ({ page }) => {
  const reference = unique('E2E-')
  await signIn(page, 'dispatcher', '/shipments')

  await page.getByRole('button', { name: 'Create shipment' }).click()
  const form = page.getByRole('dialog', { name: 'Create shipment' })
  await form.getByLabel('Reference').fill(reference)
  for (const [index, [name, latitude, longitude]] of [
    ['Hanover', '52.375', '9.732'],
    ['Hamburg', '53.551', '9.994'],
  ].entries()) {
    await form
      .getByLabel('Name or address')
      .nth(index)
      .fill(name ?? '')
    await form
      .getByLabel('Latitude')
      .nth(index)
      .fill(latitude ?? '')
    await form
      .getByLabel('Longitude')
      .nth(index)
      .fill(longitude ?? '')
  }
  await form.getByRole('button', { name: 'Create shipment' }).click()
  await expect(heading(page, reference)).toBeVisible()
  await expect(page.getByText('The arrival time is estimated once')).toBeVisible()

  await page.getByRole('button', { name: 'Assign', exact: true }).click()
  const assign = page.getByRole('dialog', { name: `Assign ${reference}` })
  // Who is under way is shown with the shipment, and cannot be chosen.
  await expect(assign.getByRole('radio', { name: /^B-NL 136 .*NL-2026-4100/ })).toBeDisabled()
  for (const group of ['Vehicle', 'Driver'])
    await assign
      .getByRole('group', { name: group })
      .locator('input[type=radio]:enabled')
      .first()
      .check()
  await assign.getByRole('button', { name: 'Assign shipment' }).click()
  await expect(page.getByRole('button', { name: 'End assignment' })).toBeVisible()

  await page.getByRole('button', { name: 'Start trip' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Start trip' }).click()
  await expect(page.getByText('In transit').first()).toBeVisible()

  await page.getByRole('button', { name: 'Mark as delivered' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Mark as delivered' }).click()
  await expect(page.getByText('Delivered').first()).toBeVisible()
  await expect(page.getByRole('button', { name: 'Cancel shipment' })).toBeHidden()

  // The vehicle and the driver are free for others only when the assignment ends.
  await page.getByRole('button', { name: 'End assignment' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'End assignment' }).click()
  await expect(page.getByText('Not assigned.')).toBeVisible()

  await page.getByRole('link', { name: 'Shipments', exact: true }).first().click()
  await page.getByLabel('Reference').fill(reference)
  await expect(page.getByRole('row')).toHaveCount(2)
  await expect(page.getByRole('row', { name: new RegExp(reference) })).toContainText('Delivered')
})

test('shows what is wrong with a delayed shipment, and an alert is taken care of', async ({
  page,
}) => {
  await signIn(page, 'dispatcher', '/shipments')
  await page.getByLabel('Reference').fill('4101')
  await page.getByRole('link', { name: 'NL-2026-4101' }).click()
  await expect(page.getByText('Severely delayed').first()).toBeVisible()
  await expect(page.getByText(/after the deadline/).first()).toBeVisible()
  await page.getByRole('link', { name: 'Events' }).click()
  await expect(page.getByText('Trip started')).toBeVisible()

  await page.getByRole('link', { name: 'Alerts', exact: true }).click()
  const row = page.getByRole('row', { name: /Shipment delayed/ })
  await expect(row).toContainText('NL-2026-4101')
  await row.getByRole('button', { name: 'Shipment delayed' }).click()
  const alert = page.getByRole('dialog')
  // Neither ids nor times of another zone.
  await expect(alert).not.toContainText(/[0-9a-f]{8}-[0-9a-f]{4}-|T\d\d:\d\d:\d\d/)
  await alert.getByRole('button', { name: 'Acknowledge', exact: true }).click()
  await alert.getByLabel(/^Note/).fill('The customer knows')
  await alert.getByRole('button', { name: 'Acknowledge alert' }).click()
  await expect(alert.getByText('Acknowledged').first()).toBeVisible()
  await expect(alert).toContainText('The customer knows')
})

test('a fleet manager adds a vehicle, plans its maintenance and equips it', async ({ page }) => {
  const registration = unique('T-')
  await signIn(page, 'manager', '/vehicles')
  await page.getByRole('button', { name: 'Add vehicle' }).click()
  let dialog = page.getByRole('dialog', { name: 'Add vehicle' })
  await dialog.getByLabel('Registration').fill(registration)
  await dialog.getByLabel('Type').fill('van')
  await dialog.getByRole('button', { name: 'Add vehicle' }).click()
  await expect(heading(page, new RegExp(registration))).toBeVisible()

  const tabs = page.getByRole('navigation', { name: 'Vehicle' })
  await tabs.getByRole('link', { name: 'Maintenance' }).click()
  await page.getByRole('button', { name: /Schedule/ }).click()
  dialog = page.getByRole('dialog')
  await dialog.getByLabel('What is to be done').fill('First inspection')
  await dialog.getByLabel('Kind').selectOption('Inspection')
  await dialog.getByRole('button', { name: 'Schedule maintenance' }).click()
  await expect(page.getByRole('row', { name: /First inspection/ })).toContainText('Scheduled')

  const serial = unique('TRK-')
  await page.getByRole('link', { name: 'Devices', exact: true }).click()
  await page.getByRole('button', { name: 'Register device' }).click()
  dialog = page.getByRole('dialog')
  await dialog.getByLabel('Serial number').fill(serial)
  await dialog.getByRole('button', { name: 'Register device' }).click()
  await expect(heading(page, serial)).toBeVisible()

  await page.getByRole('button', { name: 'Put in a vehicle' }).click()
  dialog = page.getByRole('dialog')
  await dialog.getByRole('searchbox').fill(registration)
  await dialog.getByRole('radio', { name: new RegExp(registration) }).check()
  await dialog.getByRole('button', { name: 'Put in vehicle' }).click()
  await expect(page.getByRole('link', { name: registration })).toBeVisible()

  // The credential is shown once and is nowhere to be found afterwards.
  await page.getByRole('link', { name: 'Credentials', exact: true }).click()
  await page.getByRole('button', { name: 'Issue credential' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Issue credential' }).click()
  dialog = page.getByRole('dialog', { name: 'Copy the credential now' })
  const token = (await dialog.locator('code').first().textContent()) ?? ''
  expect(token.length).toBeGreaterThan(20)
  await dialog
    .getByRole('button', { name: /copied|Done|Close/i })
    .last()
    .click()
  await expect(dialog).toBeHidden()
  expect(await page.content()).not.toContain(token)
  expect(await page.evaluate(() => JSON.stringify([localStorage, sessionStorage]))).not.toContain(
    token,
  )

  await page.getByRole('button', { name: 'Revoke' }).click()
  dialog = page.getByRole('dialog')
  await dialog.getByRole('textbox').fill('End of the test')
  await dialog.getByRole('button', { name: 'Revoke credential' }).click()
  await expect(page.getByRole('row', { name: /Revoked/ })).toBeVisible()
})
