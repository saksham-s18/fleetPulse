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
  '/account',
]

async function visit(page: Page, path: string, shipment: string) {
  await page.goto(path.replace('/shipments/@', shipment))
  await expect(page.getByRole('heading', { level: 1 })).toBeVisible()
  await expect(page.getByLabel('Loading')).toHaveCount(0)
  await expect(page.locator('.skeleton')).toHaveCount(0)
}

async function anyShipment(page: Page) {
  await page.goto('/shipments?q=4101')
  const link = page.getByRole('link', { name: 'NL-2026-4101' })
  return (await link.getAttribute('href')) ?? ''
}

for (const scheme of ['light', 'dark'] as const) {
  test(`has no accessibility violations (${scheme})`, async ({ page }) => {
    test.setTimeout(120_000)
    await page.emulateMedia({ colorScheme: scheme, reducedMotion: 'reduce' })
    await signIn(page, 'owner')
    const shipment = await anyShipment(page)
    const found: string[] = []
    for (const path of PAGES) {
      await visit(page, path, shipment)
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
    test.setTimeout(90_000)
    await page.setViewportSize({ width, height: 844 })
    await signIn(page, 'owner')
    const shipment = await anyShipment(page)
    for (const path of PAGES) {
      await visit(page, path, shipment)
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
