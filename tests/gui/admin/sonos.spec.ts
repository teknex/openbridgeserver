import { expect, test } from '@playwright/test'
import { apiDelete, apiPost } from '../helpers'

test('Sonos labels focus the controls in their own expanded row', async ({ page }) => {
  const ids: string[] = []
  try {
    for (const n of [1, 2]) {
      const instance = await apiPost('/api/v1/adapters/instances', {
        name: `E2E-Sonos-${Date.now()}-${n}`,
        adapter_type: 'SONOS',
        enabled: false,
        config: { host: `127.0.0.${n}`, player_id: `RINCON_00112233445${n}01400` },
      }) as { id: string }
      ids.push(instance.id)
    }
    await page.goto('/adapters')
    for (const id of ids) {
      await page.getByTestId(`btn-expand-${id}`).click()
      await expect(page.getByTestId(`adapter-row-${id}`).getByTestId('config-field-playback')).toBeVisible()
    }
    for (const id of ids) {
      const row = page.getByTestId(`adapter-row-${id}`)
      await row.locator('label', { hasText: 'IPv4-Adresse' }).click()
      await expect(row.getByTestId('config-field-host')).toBeFocused()
      await row.locator('label', { hasText: 'Katalogwiedergabe' }).click()
      await expect(row.getByTestId('config-field-playback')).toBeFocused()
    }
  } finally {
    for (const id of ids) await apiDelete(`/api/v1/adapters/instances/${id}`)
  }
})
