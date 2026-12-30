<template>
  <section class="space-y-3 my-4 text-sm" aria-live="polite">
    <h3 class="font-semibold">{{ $t('adapters.sonos.overview') }}</h3>
    <template v-if="state">
      <p>{{ $t('adapters.sonos.state.' + state.reason) }}</p>
      <p>{{ $t('adapters.sonos.poll') }} {{ state.last_poll || '—' }} · {{ $t('adapters.sonos.change') }} {{ state.last_change || '—' }}</p>
      <p v-if="last" class="break-words">
        {{ $t('adapters.sonos.last') }} {{ last.time }} · {{ last.op }} {{ last.episode }} {{ last.order }}
        · {{ last.number }} · {{ last.phase }} {{ last.reason }}
      </p>
      <div v-if="state.uncertain || state.pending" class="p-3 border rounded space-y-2">
        <p v-if="state.pending">{{ $t('adapters.sonos.pending') }}</p>
        <label v-if="state.uncertain" class="block">
          {{ $t('adapters.sonos.bound', { n: state.high_water }) }}
          <input v-model.number="bound" type="number" class="input" :min="state.high_water" step="1" />
        </label>
        <label class="flex items-center gap-2">
          <input v-model="confirmed" type="checkbox" /> {{ $t('adapters.sonos.confirm') }}
        </label>
        <button type="button" class="btn-secondary" :disabled="!eligible || saving" @click="recover">{{ $t('adapters.sonos.recover') }}</button>
      </div>
    </template>
    <p v-if="failed" role="alert">{{ $t('adapters.sonos.failure') }}</p>
    <ul class="divide-y divide-slate-300 dark:divide-slate-700">
      <li v-for="(spec, key) in metrics" :key="key" class="py-2 grid gap-1 sm:grid-cols-2">
        <span><code>{{ key }}</code> · {{ spec.type }} · {{ spec.direction }}<br>{{ $t('adapters.bindingForm.sonos.' + key) }}</span>
        <div>
          <p>{{ $t(spec.mode === 'read' ? 'adapters.sonos.allModes' : 'adapters.sonos.mode.' + spec.mode) }}</p>
          <RouterLink v-for="b in bindings.filter(row => row.config.metric === key)" :key="b.binding_id"
            class="block underline break-all" :to="{ name: 'DataPointDetail', params: { id: b.datapoint_id } }">
            {{ b.datapoint_name }} {{ b.enabled ? '' : $t('adapters.sonos.off') }}
          </RouterLink>
        </div>
      </li>
    </ul>
  </section>
</template>

<script setup>
import { computed, ref, watch } from 'vue'
import { adapterApi } from '@/api/client'

const props = defineProps({ instance: { type: Object, required: true } })
const emit = defineEmits(['refresh'])
const metrics = ref({})
const bindings = ref([])
const failed = ref(false)
const saving = ref(false)
const confirmed = ref(false)
const bound = ref('')
const state = computed(() => props.instance.sonos)
const last = computed(() => state.value?.last_result)
const eligible = computed(() => confirmed.value && (!state.value.uncertain ||
  (Number.isSafeInteger(bound.value) && bound.value >= state.value.high_water)))

watch(() => state.value?.confirmation, () => {
  confirmed.value = false
  bound.value = ''
})

watch([() => props.instance.id, () => props.instance.bindings], async ([id], _, cleanup) => {
  let stale = false
  cleanup(() => { stale = true })
  bindings.value = []
  try {
    const [schema, rows] = await Promise.all([adapterApi.bindingSchema('SONOS'), adapterApi.instanceBindings(id)])
    if (stale) return
    metrics.value = schema.data.metrics
    bindings.value = rows.data
    failed.value = false
  } catch {
    if (!stale) failed.value = true
  }
}, { immediate: true })

async function recover() {
  saving.value = true
  try {
    await adapterApi.recoverSonos(props.instance.id, {
      confirmation: state.value.confirmation,
      verified_high_water: state.value.uncertain ? bound.value : null,
    })
    failed.value = false
    emit('refresh')
  } catch {
    failed.value = true
  } finally {
    confirmed.value = false
    saving.value = false
  }
}
</script>
