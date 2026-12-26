import { expect, heading, menu, PASSWORD, signIn, test } from './support'

test('signs in, keeps the address asked for, and signs out everywhere', async ({
  page,
  context,
}) => {
  await page.goto('/shipments?status=in_transit')
  await page.getByLabel('E-mail').fill('commuter@example.test')
  await page.getByLabel('Password').fill('not-the-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('alert')).toHaveText('The e-mail or password is not correct.')

  await page.getByLabel('Password').fill(PASSWORD)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(heading(page, 'Shipments')).toBeVisible()
  await expect(page).toHaveURL(/status=in_transit/)

  // The browser keeps the session where scripts cannot read it.
  const cookies = await context.cookies()
  expect(cookies.map(({ httpOnly, sameSite, secure }) => ({ httpOnly, sameSite, secure }))).toEqual(
    [{ httpOnly: true, sameSite: 'Strict', secure: true }],
  )
  expect(await page.evaluate(() => document.cookie)).toBe('')
  const stored = await page.evaluate(() => JSON.stringify([localStorage, sessionStorage]))
  expect(stored).not.toMatch(/eyJ|token/i)

  const second = await context.newPage()
  await second.goto('/vehicles')
  await expect(heading(second, 'Vehicles')).toBeVisible()

  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page.getByText('You are signed out.')).toBeVisible()
  await expect(second.getByRole('button', { name: 'Sign in' })).toBeVisible()
  await page.reload()
  await expect(page.getByRole('button', { name: 'Sign in' })).toBeVisible()
  expect(await context.cookies()).toEqual([])
})

test('survives reloads, also hasty ones', async ({ page }) => {
  await signIn(page, 'analyst', '/vehicles')
  await expect(heading(page, 'Vehicles')).toBeVisible()
  for (let time = 0; time < 4; time++) {
    // Interrupts whatever the page is doing, a renewal of the session included.
    void page.reload({ waitUntil: 'commit' }).catch(() => undefined)
    await page.waitForTimeout(120)
  }
  await page.reload()
  await expect(heading(page, 'Vehicles')).toBeVisible()
  // Another reload shows that the server did not take it for a stolen session.
  await page.reload()
  await expect(heading(page, 'Vehicles')).toBeVisible()
})

test('asks for a new sign-in once the session is over, then goes on', async ({ page, context }) => {
  await page.clock.install()
  await signIn(page, 'dispatcher', '/shipments')
  await expect(heading(page, 'Shipments')).toBeVisible()

  await page.getByLabel('Status').selectOption('In transit')
  await expect(page).toHaveURL(/status=in_transit/)

  // Nobody touches the page: it finds out with what it asks for every minute.
  await context.clearCookies()
  await page.clock.fastForward('20:00')
  await expect(async () => {
    await page.clock.fastForward('01:00')
    await expect(page.getByText(/Your session has ended/)).toBeVisible({ timeout: 1_000 })
  }).toPass({ timeout: 20_000 })
  await expect(page.getByRole('table')).toBeHidden()
  await page.getByLabel('E-mail').fill('dispatcher@example.test')
  await page.getByLabel('Password').fill(PASSWORD)
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(heading(page, 'Shipments')).toBeVisible()
  await expect(page).toHaveURL(/status=in_transit/)
})

test('explains a suspended organization and a missing one', async ({ page }) => {
  await signIn(page, 'dormant')
  await expect(heading(page, 'Dormant Freight is suspended')).toBeVisible()
  await expect(menu(page)).toBeHidden()
  const signedOut = page.waitForResponse((answer) => answer.request().method() === 'DELETE')
  await page.getByRole('button', { name: 'Sign out' }).click()
  await signedOut

  await signIn(page, 'nobody')
  await expect(heading(page, 'You do not belong to an organization')).toBeVisible()
})
