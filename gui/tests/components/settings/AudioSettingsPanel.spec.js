import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import AudioSettingsPanel from '@/components/settings/AudioSettingsPanel.vue'
import ConfirmDialog from '@/components/ui/ConfirmDialog.vue'
import api from '@/api/client'
import { copyText } from '@/utils/clipboard'

vi.mock('@/utils/clipboard', () => ({ copyText: vi.fn() }))
const clip = { name: 'Tür', media_id: 'clip_12', size: 1200, duration: 1.5 }
const list = (items = [clip]) => ({ data: { items, used_bytes: 1200, max_bytes: 20971520 } })
let wrapper

beforeEach(() => {
  vi.spyOn(api, 'get').mockResolvedValue(list())
  vi.spyOn(api, 'post').mockResolvedValue({ data: clip })
  vi.spyOn(api, 'delete').mockResolvedValue({})
  vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:test')
  vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {})
  vi.spyOn(HTMLMediaElement.prototype, 'play').mockResolvedValue()
  vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {})
})

async function panel() {
  wrapper = mount(AudioSettingsPanel, { global: { stubs: { AudioDeliverySettings: true, ConfirmDialog: true, HelpButton: true } } })
  await flushPromises()
}

afterEach(() => {
  if (wrapper.exists()) wrapper.unmount()
  vi.restoreAllMocks()
})

async function click(text) {
  await wrapper.findAll('button').find(b => b.text() === text).trigger('click')
  await flushPromises()
}

async function upload(name) {
  const file = new File(['mp3'], 'bell.mp3')
  Object.defineProperty(wrapper.get('input[type=file]').element, 'files', { configurable: true, value: [file] })
  await wrapper.get('input:not([type])').setValue(name)
  await wrapper.get('form').trigger('submit')
  await flushPromises()
}

it('uploads a single named file, resets the form and copies a reusable ID', async () => {
  api.get.mockResolvedValueOnce(list([]))
  await panel()
  expect(wrapper.text()).toContain('Noch keine Aufnahmen')
  await upload('Tür')
  const [path, body] = api.post.mock.calls[0]
  expect(path).toBe('/audio')
  expect(body.get('name')).toBe('Tür')
  expect(body.get('file').name).toBe('bell.mp3')
  expect(wrapper.get('input:not([type])').element.value).toBe('')
  expect(wrapper.text()).toContain(clip.media_id)
  copyText.mockRejectedValueOnce(new Error())
  await click('ID kopieren')
  expect(wrapper.get('[role=alert]').text()).toContain('manuell')
  await click('ID kopieren')
  expect(copyText).toHaveBeenCalledWith(clip.media_id)
  expect(wrapper.text()).toContain('ID kopiert')
  await click('ID kopiert')
  expect(copyText).toHaveBeenCalledTimes(3)
})

it('previews only on click, releases the object URL and confirms deletion by ID', async () => {
  await panel()
  expect(HTMLMediaElement.prototype.play).not.toHaveBeenCalled()
  api.get.mockResolvedValueOnce({ data: new Blob(['bell']) })
  await click('Anhören')
  expect(api.get).toHaveBeenCalledWith('/audio/clip_12/preview', { responseType: 'blob' })
  expect(HTMLMediaElement.prototype.play).toHaveBeenCalledOnce()
  await click('Löschen')
  const dialog = wrapper.getComponent(ConfirmDialog)
  expect(dialog.props('message')).toContain('Tür')
  expect(dialog.props('message')).toContain(clip.media_id)
  dialog.vm.$emit('update:modelValue', false)
  expect(api.delete).not.toHaveBeenCalled()
  await click('Löschen')
  api.get.mockResolvedValueOnce(list([]))
  wrapper.getComponent(ConfirmDialog).vm.$emit('confirm')
  await flushPromises()
  expect(api.delete).toHaveBeenCalledWith('/audio/clip_12')
  expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:test')
  expect(wrapper.find('audio').exists()).toBe(false)
})

it('keeps the preview across refreshes until another tab deletes the recording', async () => {
  const next = { ...clip, name: 'Gong', media_id: 'clip_34' }
  await panel()
  api.get.mockResolvedValueOnce({ data: new Blob(['bell']) })
  await click('Anhören')
  api.get.mockResolvedValueOnce(list([clip, next]))
  await upload(next.name)
  expect(wrapper.get('audio').element.src).toBe('blob:test')
  expect(URL.revokeObjectURL).not.toHaveBeenCalled()

  api.get.mockResolvedValueOnce(list([next, { ...clip, name: 'Alarm', media_id: 'clip_56' }]))
  await upload('Alarm')
  expect(wrapper.find('audio').exists()).toBe(false)
  expect(HTMLMediaElement.prototype.pause).toHaveBeenCalledOnce()
  expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:test')

  api.get.mockResolvedValueOnce({ data: new Blob(['gong']) })
  await click('Anhören')
  expect(api.get).toHaveBeenLastCalledWith('/audio/clip_34/preview', { responseType: 'blob' })
  expect(HTMLMediaElement.prototype.play).toHaveBeenCalledTimes(2)
  wrapper.unmount()
  expect(URL.revokeObjectURL).toHaveBeenCalledTimes(2)
})

it('can delete without preview and releases audio on navigation', async () => {
  await panel()
  await click('Löschen')
  wrapper.getComponent(ConfirmDialog).vm.$emit('confirm')
  await flushPromises()
  await click('Anhören')
  wrapper.unmount()
  expect(URL.revokeObjectURL).toHaveBeenCalledOnce()
})

it('ignores late preview and upload responses after navigation', async () => {
  await panel()
  const pending = Promise.withResolvers()
  api.get.mockReturnValueOnce(pending.promise)
  await click('Anhören')
  wrapper.unmount()
  pending.resolve({ data: new Blob() })
  await flushPromises()
  expect(URL.createObjectURL).not.toHaveBeenCalled()
  await panel()
  const upload = Promise.withResolvers()
  api.post.mockReturnValueOnce(upload.promise)
  await wrapper.get('form').trigger('submit')
  wrapper.unmount()
  upload.resolve()
  await flushPromises()
  expect(api.get).toHaveBeenCalledTimes(3)
})

it.each([['duplicate', 'vergeben'], ['unknown', 'fehlgeschlagen'], [null, 'fehlgeschlagen']])('translates errors for %s', async (detail, text) => {
  api.get.mockRejectedValueOnce({ response: { data: { detail } } })
  await panel()
  expect(wrapper.get('[role=alert]').text()).toContain(text)
})
