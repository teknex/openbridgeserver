import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import AudioDeliverySettings from '@/components/settings/AudioDeliverySettings.vue'
import ConfirmDialog from '@/components/ui/ConfirmDialog.vue'
import api from '@/api/client'

const originalUrl = window.location.href
const path = '/audio/delivery'
const defaults = { enabled: false, source: 'default', base_url: null, allowed_networks: [], startup_enabled: false }
const address = 'http://192.168.10.5:8080'
const active = { ...defaults, enabled: true, source: 'admin', base_url: address, allowed_networks: ['192.168.10.0/24'] }
let panel

beforeEach(() => {
  vi.spyOn(api, 'get').mockResolvedValue({ data: defaults })
  vi.spyOn(api, 'put').mockResolvedValue({ data: active })
  vi.spyOn(api, 'delete').mockResolvedValue({ data: defaults })
})

afterEach(() => {
  panel.unmount()
  window.happyDOM.setURL(originalUrl)
  vi.restoreAllMocks()
})

async function open() {
  panel = mount(AudioDeliverySettings, { global: { stubs: { ConfirmDialog: true, HelpButton: true } } })
  await flushPromises()
  panel.element.open = true
}

const field = id => panel.get(`[data-testid="delivery-${id}"]`)

async function save() {
  await panel.get('form').trigger('submit')
  await flushPromises()
}

it('offers editable private LAN examples without enabling delivery or trusting the browser origin', async () => {
  window.happyDOM.setURL(address + '/settings?tab=audio')
  await open()
  expect(api.get).toHaveBeenCalledWith(path)
  expect(field('status').text()).toBe('Deaktiviert')
  expect(field('enabled').element.checked).toBe(false)
  await field('enabled').setValue(true)
  expect(field('url').element.value).toBe('')
  expect(field('networks').element.value).toBe('')
  const [origin, example] = panel.findAll('button[type=button]')
  await origin.trigger('click')
  await example.trigger('click')
  expect(field('url').element.value).toBe(address)
  expect(field('networks').element.value).toBe('192.168.10.0/24')
  expect(field('status').text()).toBe('Deaktiviert')
  expect(api.put).not.toHaveBeenCalled()

  const url = 'https://obs.lan/media'
  await field('url').setValue(' ' + url + ' ')
  await field('networks').setValue(' 192.168.11.5\nfd00::/64 ')
  api.put.mockResolvedValueOnce({ data: { ...active, base_url: url, allowed_networks: ['192.168.11.5/32', 'fd00::/64'] } })
  await save()
  expect(api.put).toHaveBeenCalledWith(path, { enabled: true, base_url: url, allowed_networks: ['192.168.11.5', 'fd00::/64'] })
  expect(field('networks').element.value).toBe('192.168.11.5/32\nfd00::/64')
  expect(field('status').text()).toBe('Aktiviert')
  expect(panel.get('[role=status]').text()).toContain('übernommen')
  await field('url').setValue('http://obs.lan')
  expect(panel.find('[role=status]').exists()).toBe(false)
})

it.each(['http://127.0.0.1', 'https://obs.example.org', 'http://203.0.113.5'])('does not suggest addresses for %s', async location => {
  window.happyDOM.setURL(location)
  await open()
  await field('enabled').setValue(true)
  expect(panel.findAll('button[type=button]')).toHaveLength(0)
})

it('reports missing fields and invalid values, retains edits on failure, and allows disabling with invalid drafts', async () => {
  api.get.mockResolvedValueOnce({ data: { ...active, source: 'startup', startup_enabled: true } })
  await open()
  expect(panel.text()).toContain('Startkonfiguration')
  expect(panel.find('[data-testid="delivery-restore"]').exists()).toBe(false)
  await field('url').setValue('')
  await field('networks').setValue('')
  for (const [detail, fragment] of [
    ['missingUrl', 'Basis-URL'], ['missingNetworks', 'mindestens eine'], ['invalidUrl', 'HTTP-'],
    ['invalidNetworks', 'CIDR-Präfix'], ['unknown', 'nicht bestätigt'], [[], 'nicht bestätigt'],
  ]) {
    api.put.mockRejectedValueOnce({ response: { data: { detail } } })
    await save()
    expect(panel.get('[role=alert]').text()).toContain(fragment)
    expect(field('url').element.value).toBe('')
    expect(field('status').text()).toBe('Aktiviert')
  }
  await field('url').setValue('bad address')
  await field('networks').setValue('0.0.0.0/0')
  await field('enabled').setValue(false)
  expect(panel.text()).toContain('entfernt')
  api.put.mockResolvedValueOnce({ data: { ...defaults, source: 'admin', startup_enabled: true } })
  await save()
  expect(api.put).toHaveBeenLastCalledWith(path, { enabled: false, base_url: null, allowed_networks: [] })
  expect(field('status').text()).toBe('Deaktiviert')
  expect(panel.find('[role=alert]').exists()).toBe(false)
})

it.each([true, false])('confirms the effect of restoring startup settings, enabled=%s', async enabled => {
  const source = enabled ? 'invalid' : 'admin'
  api.get.mockResolvedValueOnce({ data: { ...defaults, source, startup_enabled: enabled } })
  await open()
  if (enabled) expect(panel.text()).toContain('ungültiger')
  await field('restore').trigger('click')
  const dialog = panel.getComponent(ConfirmDialog)
  expect(dialog.props('message')).toContain(enabled ? 'Startkonfiguration aktiviert' : 'Startkonfiguration deaktiviert')
  dialog.vm.$emit('update:modelValue', false)
  expect(api.delete).not.toHaveBeenCalled()
  await field('restore').trigger('click')
  api.delete.mockResolvedValueOnce({ data: enabled ? { ...active, source: 'startup', startup_enabled: true } : defaults })
  panel.getComponent(ConfirmDialog).vm.$emit('confirm')
  await flushPromises()
  expect(api.delete).toHaveBeenCalledWith(path)
  expect(field('enabled').element.checked).toBe(enabled)
  expect(panel.find('[data-testid="delivery-restore"]').exists()).toBe(false)
})

it('offers retry instead of showing off or overwriting settings after a failed load', async () => {
  api.get.mockRejectedValueOnce(new Error())
  await open()
  expect(panel.get('[role=alert]').text()).toContain('Verbindung')
  expect(panel.find('form').exists()).toBe(false)
  const next = Promise.withResolvers()
  api.get.mockReturnValueOnce(next.promise)
  await panel.get('button').trigger('click')
  expect(panel.get('summary').text()).toContain('Laden')
  next.resolve({ data: active })
  await flushPromises()
  expect(field('url').element.value).toBe(address)
  expect(field('status').text()).toBe('Aktiviert')
  expect(api.put).not.toHaveBeenCalled()
})
