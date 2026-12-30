<template>
  <section class="space-y-3 my-4 text-sm" aria-live="polite">
    <h3 class="font-semibold">{{ $t('adapters.sonos.overview') }}</h3>
    <template v-if="state">
      <p>{{ $t('adapters.sonos.state.' + state.reason) }}</p>
      <p>{{ $t('adapters.sonos.poll') }} {{ state.last_poll || '—' }} · {{ $t('adapters.sonos.change') }} {{ state.last_change || '—' }}</p>
      <p v-if="last" class="break-words">
        {{ $t('adapters.sonos.last') }} {{ last.time }} · {{ last.op }} {{ last.session }} / {{ last.episode }}<template v-if="last.order">/{{ last.order }}</template>
        · {{ last.number }} · {{ last.phase }} {{ last.reason }}
      </p>
      <div v-if="state.pending" class="p-3 border rounded space-y-2">
        <p class="font-semibold">{{ $t('adapters.sonos.pending') }}</p>
        <p v-if="effect" class="break-words">
          {{ effect.player }} · {{ effect.number }} · {{ effect.phase }} ·
          <template v-if="effect.session">{{ effect.session }} / {{ effect.episode }}/{{ effect.order }}</template>
          <template v-else>{{ $t('adapters.sonos.noKey') }}</template>
        </p>
        <p>{{ $t('adapters.sonos.action') }}</p>
        <template v-if="state.confirmation">
          <label class="flex items-center gap-2">
            <input v-model="confirmed" type="checkbox" /> {{ $t('adapters.sonos.confirm') }}
          </label>
          <button type="button" class="btn-secondary" :disabled="!confirmed || saving" @click="recover">{{ $t('adapters.sonos.recover') }}</button>
        </template>
        <p v-else>{{ $t('adapters.sonos.manual') }}</p>
      </div>
    </template>
    <div v-if="retired.length">
      <p>{{ $t('adapters.sonos.retired') }}</p>
      <RouterLink v-for="b in retired" :key="b.binding_id" class="block underline break-all"
        :to="{ name: 'DataPointDetail', params: { id: b.datapoint_id } }">
        {{ b.datapoint_name }} · {{ b.config.metric }}
      </RouterLink>
    </div>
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
const state = computed(() => props.instance.sonos)
const last = computed(() => state.value?.last_result)
const effect = computed(() => state.value?.pending_effect)
const retired = computed(() => bindings.value.filter(b =>
  !b.enabled && ['clip_play', 'clip_cancel', 'clip_status'].includes(b.config.metric)))

watch(() => state.value?.confirmation, () => {
  confirmed.value = false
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
