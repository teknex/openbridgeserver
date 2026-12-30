import { describe, expect, it, vi } from 'vitest'

const client = vi.hoisted(() => ({
  interceptors: { request: { use: vi.fn() }, response: { use: vi.fn() } },
  get: vi.fn(),
  post: vi.fn(),
}))
vi.mock('axios', () => ({ default: { create: () => client } }))

describe('Sonos instance actions', () => {
  it('uses the same instance for the permitted objects and verified recovery', async () => {
    const { adapterApi } = await import('@/api/client')
    const evidence = { confirmation: 'current', verified_high_water: 42 }
    await adapterApi.instanceBindings('studio')
    await adapterApi.recoverSonos('studio', evidence)
    expect(client.get).toHaveBeenCalledWith('/adapters/instances/studio/bindings')
    expect(client.post).toHaveBeenCalledWith('/adapters/instances/studio/sonos/recover', evidence)
  })
})
