import AxeBuilder from '@axe-core/playwright'
import type { Page } from '@playwright/test'
import { expect, heading, signIn, test } from './support'

const PAGES = [
  '/',
  '/map',
  '/shipments',
  '/shipments/@',
  '/vehicles',
  '/drivers',
  '/devices',
  '/alerts',
  '/notifications',
  '/notifications/preferences',
  '/analytics',
  '/analytics/shipments',
  '/analytics/routes',
  '/reports',
  '/maintenance',
  '/maintenance/running',
  '/maintenance/history',
  '/maintenance/record/@',
  '/routes',
  '/routes/@',
  '/routes/@/edit',
  '/geofences',
  '/geofences/@',
  '/geofences/@/edit',
  '/organization',
  '/organization/members',
  '/organization/invitations',
  '/organization/activity',
  '/invitation',
  '/register',
  '/account',
]
/** Where to find one of each, for the addresses above that need a record. */
const RECORDS = {
  '/shipments/@': ['/shipments?q=4101', 'NL-2026-4101'],
  '/maintenance/record/@': ['/maintenance', 'General inspection'],
  '/routes/@': ['/routes', 'Berlin to Hamburg'],
  '/geofences/@': ['/geofences', 'Wittstock interchange'],
} as const

type Records = Map<string, string>

async function visit(page: Page, path: string, records: Records) {
  const place = Object.keys(RECORDS).find((base) => path.startsWith(base))
  await page.goto(place ? path.replace(place, records.get(place) ?? '') : path)
  await expect(page.getByRole('heading', { level: 1 })).toBeVisible()
  await expect(page.getByLabel('Loading')).toHaveCount(0)
  await expect(page.locator('.skeleton')).toHaveCount(0)
}

async function findRecords(page: Page): Promise<Records> {
  const found: Records = new Map()
  for (const [base, [list, name]] of Object.entries(RECORDS)) {
    await page.goto(list)
    const link = page.getByRole('table').getByRole('link', { name })
    found.set(base, (await link.getAttribute('href')) ?? '')
  }
  return found
}

test('without motion, nothing moves and another theme is there at once', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'light', reducedMotion: 'reduce' })
  await page.goto('/register')
  await expect(page.getByLabel('Your e-mail')).toBeVisible()
  const seen = await page.evaluate(() => {
    const color = (element: Element) => getComputedStyle(element).color
    const labels = [...document.querySelectorAll('label')]
    const before = labels.map(color)
    document.documentElement.dataset.theme = 'dark'
    const after = labels.map(color)
    const placeholder = document.createElement('div')
    placeholder.className = 'skeleton'
    placeholder.append(document.createElement('span'))
    document.body.append(placeholder)
    return {
      before,
      after,
      ink: color(document.documentElement),
      moving: document.getAnimations().length,
    }
  })
  expect(seen.before).not.toContain(seen.ink)
  expect(new Set(seen.after)).toEqual(new Set([seen.ink]))
  expect(seen.moving).toBe(0)
})

for (const scheme of ['light', 'dark'] as const) {
  test(`has no accessibility violations (${scheme})`, async ({ page }) => {
    test.setTimeout(180_000)
    await page.emulateMedia({ colorScheme: scheme, reducedMotion: 'reduce' })
    await signIn(page, 'owner')
    const records = await findRecords(page)
    const found: string[] = []
    for (const path of PAGES) {
      await visit(page, path, records)
      const { violations } = await new AxeBuilder({ page })
        .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa', 'best-practice'])
        .analyze()
      for (const { id, nodes } of violations)
        found.push(`${path}: ${id}: ${nodes.map((node) => node.target.join(' ')).join(' | ')}`)
    }
    expect(found).toEqual([])
  })
}

for (const width of [390, 820]) {
  test(`fits a window of ${width} pixels`, async ({ page }) => {
    test.setTimeout(150_000)
    await page.setViewportSize({ width, height: 844 })
    await signIn(page, 'owner')
    const records = await findRecords(page)
    for (const path of PAGES) {
      await visit(page, path, records)
      const beyond = await page.evaluate(
        () => document.documentElement.scrollWidth - window.innerWidth,
      )
      expect(beyond, path).toBeLessThanOrEqual(0)
    }
    const button = page.getByRole('button', { name: 'Menu' })
    await button.click()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toBeHidden()
    await expect(button).toBeFocused()
    await button.click()
    await page.mouse.click(width - 5, 400)
    await expect(page.getByRole('dialog')).toBeHidden()
    await expect(button).toBeFocused()
    await button.click()
    await page.getByRole('dialog').getByRole('link', { name: 'Drivers' }).click()
    await expect(heading(page, 'Drivers')).toBeVisible()
    await expect(page.getByRole('dialog')).toBeHidden()
  })
}

test('works with the keyboard alone', async ({ page }) => {
  await signIn(page, 'manager', '/vehicles')
  await expect(heading(page, 'Vehicles')).toBeVisible()
  await page.keyboard.press('Tab')
  await expect(page.getByRole('link', { name: 'Skip to content' })).toBeFocused()

  const add = page.getByRole('button', { name: 'Add vehicle' })
  await add.focus()
  await page.keyboard.press('Enter')
  const dialog = page.getByRole('dialog', { name: 'Add vehicle' })
  await expect(dialog).toBeVisible()
  // The focus moves into the dialog, stays there, and comes back.
  for (let step = 0; step < 12; step++) {
    await page.keyboard.press('Tab')
    const outside = await page.evaluate(
      () => document.activeElement !== document.body && !document.activeElement?.closest('dialog'),
    )
    expect(outside).toBe(false)
  }
  await page.keyboard.press('Escape')
  await expect(dialog).toBeHidden()
  await expect(add).toBeFocused()
})
