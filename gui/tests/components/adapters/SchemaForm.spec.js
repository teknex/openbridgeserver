import { describe, expect, it } from 'vitest'
import { mount } from '@vue/test-utils'

import SchemaForm from '@/components/adapters/SchemaForm.vue'

describe('SchemaForm', () => {
  it('renders descriptions for boolean fields', () => {
    const wrapper = mount(SchemaForm, {
      props: {
        schema: {
          type: 'object',
          properties: {
            serialize_reads: {
              type: 'boolean',
              title: 'Serialize reads',
              description: 'Use this when a Modbus TCP device cannot handle parallel reads.',
              default: true,
            },
          },
        },
        modelValue: {},
      },
    })

    expect(wrapper.get('[data-testid="config-field-serialize_reads"]').element.checked).toBe(true)
    expect(wrapper.text()).toContain('Serialize reads')
    expect(wrapper.text()).toContain('Use this when a Modbus TCP device cannot handle parallel reads.')
  })

  it('keeps labels local to each form and IDs stable across updates', async () => {
    const properties = {
      host: { type: 'string' },
      playback: { type: 'string', enum: ['read', 'native'] },
      enabled: { type: 'boolean' },
      port: { type: 'integer' },
      interval: { type: 'number' },
      secret: { type: 'string', format: 'password' },
    }
    const wrapper = mount({
      components: { SchemaForm },
      props: ['schema', 'host'],
      template: '<SchemaForm v-for="n in 2" :key="n" :schema="schema" :model-value="{ host }" />',
    }, { props: { schema: { properties }, host: 'first' }, attachTo: document.body })

    try {
      const fields = wrapper.findAll('[data-testid^="config-field-"]')
      const ids = fields.map(field => field.element.id)
      expect(new Set(ids).size).toBe(2 * Object.keys(properties).length)
      await wrapper.setProps({ host: 'updated' })
      expect(wrapper.findAll('[data-testid^="config-field-"]').map(field => field.element.id)).toEqual(ids)
      for (const field of fields) {
        const label = field.element.closest('.form-group').querySelector('label')
        expect(label.control).toBe(field.element)
      }
    } finally {
      wrapper.unmount()
    }
  })
})
