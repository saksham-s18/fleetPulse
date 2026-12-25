import { expect, heading, menu, signIn, test, type Person } from './support'

const CASES: {
  person: Person
  may: [path: string, action: string][]
  mayNot: [path: string, action: string][]
}[] = [
  {
    person: 'analyst',
    may: [
      ['/analytics/fleet', 'Fleet utilization as CSV'],
      ['/notifications', 'Preferences'],
    ],
    mayNot: [
      ['/shipments', 'Create shipment'],
      ['/vehicles', 'Add vehicle'],
      ['/drivers', 'Add driver'],
      ['/devices', 'Register device'],
      ['/reports', 'Schedule a report'],
    ],
  },
  {
    person: 'dispatcher',
    may: [['/shipments', 'Create shipment']],
    mayNot: [
      ['/vehicles', 'Add vehicle'],
      ['/devices', 'Register device'],
      ['/reports', 'Schedule a report'],
    ],
  },
  {
    person: 'manager',
    may: [
      ['/shipments', 'Create shipment'],
      ['/vehicles', 'Add vehicle'],
      ['/drivers', 'Add driver'],
      ['/devices', 'Register device'],
      ['/reports', 'Schedule a report'],
    ],
    mayNot: [],
  },
]

for (const { person, may, mayNot } of CASES) {
  test(`offers the ${person} what the role includes`, async ({ page }) => {
    await signIn(page, person)
    await expect(heading(page, 'Overview')).toBeVisible()
    await expect(menu(page).getByRole('link')).toHaveCount(10)
    const action = (name: string) =>
      page.getByRole('button', { name }).or(page.getByRole('link', { name })).first()
    for (const [path, name] of may) {
      await page.goto(path)
      await expect(action(name)).toBeVisible()
    }
    for (const [path, name] of mayNot) {
      await page.goto(path)
      await expect(page.getByRole('heading', { level: 1 })).toBeVisible()
      // The data is there, so what is missing is missing for good.
      await expect(page.getByRole('table').first()).toBeVisible()
      await expect(action(name)).toBeHidden()
    }
  })
}

test('an analyst sees a shipment without any way to change it', async ({ page }) => {
  await signIn(page, 'analyst', '/shipments?q=4100')
  await page.getByRole('link', { name: 'NL-2026-4100' }).click()
  await expect(page.getByText('Expected arrival')).toBeVisible()
  await expect(page.getByRole('link', { name: 'Report', exact: true })).toBeVisible()
  for (const name of ['Edit', 'Cancel shipment', 'Mark as delivered', 'End assignment', 'Change'])
    await expect(page.getByRole('button', { name, exact: true })).toBeHidden()
})
