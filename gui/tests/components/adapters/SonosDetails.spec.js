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

const sonos = {
  pending: true, confirmation: 'test', reason: 'recovery',
  pending_effect: { player: 'Studio', number: 40, session: 'original', episode: 'A', order: 1, phase: 'loading' },
  last_result: { op: 'play', session: 'later', episode: 'B', order: 1, phase: 'skipped', reason: 'recovery' },
}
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
    expect(w.text()).toContain('AudioClip aus Katalog')
    expect(w.getComponent(RouterLinkStub).text()).toBe('Bell (inaktiv)')
    expect(w.findComponent(RouterLinkStub).props('to')).toEqual({ name: 'DataPointDetail', params: { id: 'x' } })
    expect(w.find('input').exists()).toBe(false)
    w.unmount()
  })
  it('labels enabled readings as available in all modes', async () => {
    adapterApi.bindingSchema.mockResolvedValueOnce({ data: { metrics: {
      volume: { type: 'INTEGER', direction: 'SOURCE', mode: 'read' },
    } } })
    adapterApi.instanceBindings.mockResolvedValueOnce({ data: [{
      config: { metric: 'volume' }, datapoint_id: 'v', binding_id: 'b', datapoint_name: 'Volume', enabled: true,
    }] })
    const w = await panel(null)
    expect(w.text()).toContain('Alle Betriebsarten')
    expect(w.getComponent(RouterLinkStub).text()).toBe('Volume')
    w.unmount()
  })
  it.each(['success', 'denial'])('ignores a late binding %s from the previous player', async outcome => {
    const previous = Promise.withResolvers()
    adapterApi.instanceBindings.mockReturnValueOnce(previous.promise)
    const w = await panel(null)
    await w.setProps({ instance: { id: 'office' } })
    await flushPromises()
    expect(adapterApi.instanceBindings).toHaveBeenLastCalledWith('office')
    expect(w.getComponent(RouterLinkStub).text()).toContain('Bell')

    if (outcome === 'success') previous.resolve({ data: [] })
    else previous.reject(new Error('Access denied'))
    await flushPromises()
    expect(w.find('[role=alert]').exists()).toBe(false)
    expect(w.getComponent(RouterLinkStub).props('to').params.id).toBe('x')
    w.unmount()
  })
  it('identifies a former binding and an unresolved legacy effect without offering an unsafe release', async () => {
    adapterApi.instanceBindings.mockResolvedValueOnce({ data: [{
      config: { metric: 'clip_play' }, datapoint_id: 'retired', binding_id: 'old', datapoint_name: 'Old bell', enabled: false,
    }] })
    const w = await panel({ pending: true, pending_effect: { player: 'Studio', phase: 'owned', number: 7 }, reason: 'disabled' })
    expect(w.text()).toContain('Studio · 7 · owned')
    expect(w.text()).toContain('Old bell · clip_play')
    expect(w.getComponent(RouterLinkStub).props('to').params.id).toBe('retired')
    expect(w.find('input').exists()).toBe(false)
    w.unmount()
  })
  it('separates pending playback from a later refusal and clears stale confirmations', async () => {
    const w = await panel(sonos)
    expect(w.text()).toContain('loading · original / A/1')
    expect(w.text()).toContain('later / B/1')
    expect(w.text()).toContain('skipped recovery')
    const confirm = w.get('input[type=checkbox]')
    expect(w.get('button').element.disabled).toBe(true)
    await confirm.setValue(true)
    await w.get('button').trigger('click')
    await flushPromises()
    expect(adapterApi.recoverSonos).toHaveBeenCalledWith('studio', { confirmation: 'test' })
    expect(w.emitted('refresh')).toHaveLength(1)
    await confirm.setValue(true)
    await w.setProps({ instance: { id: 'studio', sonos: { ...sonos, confirmation: 'new' } } })
    expect(confirm.element.checked).toBe(false)
    adapterApi.recoverSonos.mockRejectedValueOnce(new Error())
    await confirm.setValue(true)
    await w.get('button').trigger('click')
    await flushPromises()
    expect(w.find('[role=alert]').exists()).toBe(true)
    await w.setProps({ instance: { id: 'studio', sonos: { ...sonos, pending: false } } })
    expect(w.text()).not.toContain('A/1')
    expect(w.find('button').exists()).toBe(false)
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
