import { describe, expect, it, vi } from 'vitest'
import { mount, flushPromises, RouterLinkStub } from '@vue/test-utils'
import SonosDetails from '@/components/adapters/SonosDetails.vue'
import SchemaForm from '@/components/adapters/SchemaForm.vue'
import { adapterApi } from '@/api/client'

vi.mock('@/api/client', () => ({
  adapterApi: {
    bindingSchema: vi.fn().mockResolvedValue({ data: { metrics: { audio_request: { type: 'STRING', direction: 'DEST', mode: 'native' } } } }),
    instanceBindings: vi.fn().mockResolvedValue({ data: [{ config: { metric: 'audio_request' }, datapoint_id: 'x', binding_id: 'b', datapoint_name: 'Bell', enabled: false }] }),
    recoverSonos: vi.fn(),
  },
}))

const sonos = { pending: true, uncertain: true, high_water: 40, confirmation: 'test', reason: 'recovery', last_result: { number: 40, phase: 'load_unknown' } }
async function panel(state) {
  const wrapper = mount(SonosDetails, {
    props: { instance: { id: 'studio', sonos: state } },
    global: { stubs: { RouterLink: RouterLinkStub } },
  })
  await flushPromises()
  return wrapper
}

describe('Sonos', () => {
  it('keeps catalogue actions visible, labels their prerequisites and links permitted objects', async () => {
    const w = await panel(null)
    expect(w.text()).toContain('STRING · DEST')
    expect(w.findComponent(RouterLinkStub).props('to')).toEqual({ name: 'DataPointDetail', params: { id: 'x' } })
    expect(w.find('input').exists()).toBe(false)
    w.unmount()
  })
  it('requires a checked sender bound and clears stale confirmations', async () => {
    const w = await panel(sonos)
    expect(w.text()).toContain('load_unknown')
    const confirm = w.get('input[type=checkbox]')
    await confirm.setValue(true)
    const bound = w.get('input[type=number]')
    await bound.setValue(39)
    expect(w.get('button').element.disabled).toBe(true)
    await bound.setValue(42)
    await w.get('button').trigger('click')
    await flushPromises()
    expect(adapterApi.recoverSonos).toHaveBeenCalledWith('studio', { confirmation: 'test', verified_high_water: 42 })
    expect(w.emitted('refresh')).toHaveLength(1)
    await confirm.setValue(true)
    await w.setProps({ instance: { id: 'studio', sonos: { ...sonos, confirmation: 'new', uncertain: false } } })
    expect(confirm.element.checked).toBe(false)
    adapterApi.recoverSonos.mockRejectedValueOnce(new Error())
    await confirm.setValue(true)
    await w.get('button').trigger('click')
    await flushPromises()
    expect(w.find('[role=alert]').exists()).toBe(true)
    w.unmount()
  })
  it('shows a permission failure without inventing links', async () => {
    adapterApi.instanceBindings.mockRejectedValueOnce(new Error())
    const w = await panel(null)
    expect(w.find('[role=alert]').exists()).toBe(true)
    expect(w.findComponent(RouterLinkStub).exists()).toBe(false)
    w.unmount()
  })
  it('links help, labels the selector and keeps ordinary playback disabled', () => {
    const w = mount(SchemaForm, { props: { adapterType: 'SONOS', schema: { properties: {
      playback: { type: 'string', enum: ['read', 'native'], default: 'read' },
    } } } })
    expect(w.find('[data-testid=help-button-adapter-sonos]').exists()).toBe(true)
    expect(w.get('label').attributes('for')).toBe(w.get('select').attributes('id'))
    expect(w.get('option[value=ordinary]').element.disabled).toBe(true)
    w.unmount()
  })
})
