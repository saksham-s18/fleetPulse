import { expect, heading, menu, PASSWORD, signIn, test, unique } from './support'

// Harbour Freight belongs to these tests alone, and they build on each other.
test.describe.configure({ mode: 'serial' })

const email = `${unique('new-').toLowerCase()}@example.test`

test('invites a new colleague, who creates an account and joins', async ({ page, browser }) => {
  await signIn(page, 'founder', '/organization/members')
  await page.getByRole('link', { name: 'Invite somebody' }).click()
  await page.getByRole('button', { name: 'Invite somebody' }).click()
  let dialog = page.getByRole('dialog', { name: 'Invite somebody' })
  await dialog.getByLabel('E-mail', { exact: true }).fill(email)
  await dialog.getByLabel('Role').selectOption('Analyst')
  await dialog.getByRole('button', { name: 'Create invitation' }).click()
  dialog = page.getByRole('dialog', { name: `Invitation for ${email}` })
  const link = (await dialog.locator('code').textContent()) ?? ''
  await dialog.getByRole('button', { name: 'Done' }).click()
  await expect(page.getByRole('row', { name: new RegExp(email) })).toContainText('Waiting')
  expect(await page.content()).not.toContain(link)

  const other = await browser.newContext()
  const guest = await other.newPage()
  await guest.goto(link)
  await expect(heading(guest, 'Join Harbour Freight')).toBeVisible()
  expect(guest.url()).not.toContain('code')
  await guest.getByLabel('Choose a password').fill(PASSWORD)
  await guest.getByRole('button', { name: 'Create account and join' }).click()
  await expect(heading(guest, 'Overview')).toBeVisible()
  await expect(guest.getByText('Analyst', { exact: true })).toBeVisible()

  // The link has done its work.
  await guest.goto('about:blank')
  await guest.goto(link)
  await expect(guest.getByRole('alert')).toBeVisible()
  await other.close()
})

test('a revoked invitation opens nothing', async ({ page }) => {
  const address = `${unique('late-').toLowerCase()}@example.test`
  await signIn(page, 'founder', '/organization/invitations')
  await page.getByRole('button', { name: 'Invite somebody' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('E-mail', { exact: true }).fill(address)
  await dialog.getByLabel('Role').selectOption('Dispatcher')
  await dialog.getByRole('button', { name: 'Create invitation' }).click()
  const link = (await dialog.locator('code').textContent()) ?? ''
  await dialog.getByRole('button', { name: 'Done' }).click()
  const row = page.getByRole('row', { name: new RegExp(address) })
  await row.getByRole('button', { name: /^Revoke/ }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Revoke invitation' }).click()
  await expect(row).toContainText('Revoked')
  await page.goto(link)
  await expect(page.getByRole('alert')).toBeVisible()
})

test('changes a role, suspends and removes a member, and all of it is on record', async ({
  page,
}) => {
  await signIn(page, 'founder', '/organization/members')
  const row = page.getByRole('row', { name: new RegExp(email) })
  await row.getByRole('button', { name: /^Change role/ }).click()
  await page.getByRole('dialog').getByLabel('Role').selectOption('Dispatcher')
  await page.getByRole('dialog').getByRole('button', { name: 'Save role' }).click()
  await expect(row).toContainText('Dispatcher')
  await row.getByRole('button', { name: /^Suspend/ }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Suspend member' }).click()
  await expect(row).toContainText('Suspended')
  await row.getByRole('button', { name: /^Reactivate/ }).click()
  await expect(row).toContainText('Active')
  await row.getByRole('button', { name: /^Remove/ }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Remove member' }).click()
  await expect(row).toHaveCount(0)

  await page.getByRole('link', { name: 'Activity' }).click()
  const record = page.getByRole('region', { name: 'Activity' })
  await expect(record).toContainText('Member remove')
  await expect(record).toContainText('founder@example.test')
})

test('settings change what everybody sees', async ({ page }) => {
  await signIn(page, 'founder', '/organization')
  await page.getByLabel('Contact phone').fill('+49 40 555 0100')
  await page.getByRole('button', { name: 'Save profile' }).click()
  await expect(page.getByText('Profile saved')).toBeVisible()
  await page.getByLabel('Distances in').selectOption('Miles')
  await page.getByLabel('Time zone').selectOption('Europe/Lisbon')
  await page.getByRole('button', { name: 'Save settings' }).click()
  await expect(page.getByText('Settings saved')).toBeVisible()
  await page.goto('/account')
  await expect(page.getByText('Miles')).toBeVisible()
  await expect(page.getByText('Europe/Lisbon')).toBeVisible()
})

test('hands over the ownership, leaves, and the new owner closes', async ({ page, browser }) => {
  await signIn(page, 'founder', '/organization')
  await page.getByRole('button', { name: 'Leave organization' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Leave' }).click()
  await expect(page.getByRole('dialog').getByRole('alert')).toContainText(/owner/i)
  await page.keyboard.press('Escape')

  await page.getByRole('button', { name: 'Transfer ownership' }).click()
  await page
    .getByRole('dialog')
    .getByRole('radio', { name: /clerk@example.test/ })
    .check()
  await page.getByRole('dialog').getByRole('button', { name: 'Transfer ownership' }).click()
  await expect(page.getByText('You are admin of this organization.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Close organization' })).toBeHidden()
  await page.getByRole('button', { name: 'Leave organization' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Leave' }).click()
  await expect(heading(page, 'You do not belong to an organization')).toBeVisible()

  const other = await browser.newContext()
  const heir = await other.newPage()
  await signIn(heir, 'clerk', '/organization')
  await heir.getByRole('button', { name: 'Close organization' }).click()
  await heir.getByLabel(/^Type Harbour Freight/).fill('Harbour Freight')
  await heir.getByRole('dialog').getByRole('button', { name: 'Close organization' }).click()
  await expect(heading(heir, 'Harbour Freight is closed')).toBeVisible()
  await other.close()
})

test('starts with an organization of its own', async ({ page }) => {
  const name = unique('Freight ')
  const email = `${unique('new-').toLowerCase()}@example.test`
  await page.goto('/')
  await page.getByRole('link', { name: 'Create an organization' }).click()
  await page.getByLabel('Name of the organization').fill(name)
  await page.getByLabel('Your e-mail').fill(email)
  await page.getByLabel('Choose a password').fill('too-short')
  await page.getByRole('button', { name: 'Create organization' }).click()
  await expect(page.getByText(/at least 12 characters/)).toBeVisible()
  await page.getByLabel('Choose a password').fill(PASSWORD)
  await page.getByRole('button', { name: 'Create organization' }).click()

  await expect(heading(page, 'Overview')).toBeVisible()
  await expect(menu(page).getByRole('link')).toHaveCount(14)
  await expect(page.getByRole('main').getByText(name)).toBeVisible()
  await page.goto('/vehicles')
  await expect(page.getByRole('table')).toHaveCount(0)
  await page.goto('/organization/members')
  await expect(page.getByRole('row', { name: new RegExp(email) })).toContainText('Owner')
})
