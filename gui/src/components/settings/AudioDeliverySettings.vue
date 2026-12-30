<template>
  <details class="card px-5 py-4" data-testid="audio-delivery">
    <summary class="cursor-pointer font-semibold">
      {{ t('settings.audio.delivery.title') }}
      <Badge v-if="current" class="ml-2" dot :variant="current.enabled ? 'success' : 'default'" data-testid="delivery-status">
        {{ current.enabled ? t('common.enabled') : t('common.disabled') }}
      </Badge>
      <span v-else class="ml-2 text-slate-500">{{ busy ? t('common.loading') : t('common.error') }}</span>
    </summary>
    <div class="flex items-center justify-between gap-3 mt-2">
      <p v-if="current" class="text-slate-500 dark:text-slate-400">
        {{ t('settings.audio.delivery.source.' + current.source) }}
      </p>
      <HelpButton help-id="settings-audio-delivery" />
    </div>
    <form v-if="current" @submit.prevent="save" @input="clearNotice">
      <fieldset :disabled="busy" class="flex flex-col gap-3 mt-3 min-w-0">
        <label class="flex items-center gap-2 font-medium cursor-pointer">
          <input v-model="enabled" type="checkbox" role="switch" class="size-4 rounded accent-blue-500" data-testid="delivery-enabled" />
          {{ t('settings.audio.delivery.enable') }}
        </label>
        <template v-if="enabled">
          <div>
            <label class="label" for="audio-base-url">{{ t('settings.audio.delivery.url') }}</label>
            <input id="audio-base-url" v-model="url" class="input font-mono" inputmode="url" autocomplete="off"
              spellcheck="false" data-testid="delivery-url" aria-describedby="audio-url-hint" />
            <p id="audio-url-hint" class="text-xs text-slate-500 dark:text-slate-400 mt-1">{{ t('settings.audio.delivery.urlHint') }}</p>
            <button v-if="privateHost && !url" type="button" class="btn-secondary btn-sm mt-1" @click="url = origin; clearNotice()">
              {{ t('settings.audio.delivery.useOrigin', { origin }) }}
            </button>
          </div>
          <div>
            <label class="label" for="audio-networks">{{ t('settings.audio.delivery.networks') }}</label>
            <textarea id="audio-networks" v-model="networks" rows="2" class="input font-mono" spellcheck="false"
              data-testid="delivery-networks" aria-describedby="audio-networks-hint" />
            <p id="audio-networks-hint" class="text-xs text-slate-500 dark:text-slate-400 mt-1">{{ t('settings.audio.delivery.networksHint') }}</p>
            <button v-if="privateHost && !networks" type="button" class="btn-secondary btn-sm mt-1" @click="networks = example; clearNotice()">
              {{ t('settings.audio.delivery.useExample', { example }) }}
            </button>
          </div>
          <p class="text-xs text-slate-500 dark:text-slate-400">{{ t('settings.audio.delivery.proxy') }}</p>
        </template>
        <p v-else>{{ t('settings.audio.delivery.off') }}</p>
        <p class="text-xs text-slate-500 dark:text-slate-400">{{ t('settings.audio.delivery.apply') }}</p>
        <div class="flex flex-wrap gap-2 items-center">
          <button type="submit" class="btn-primary btn-sm" data-testid="delivery-save">
            {{ busy ? t('common.saving') : t('common.save') }}
          </button>
          <button v-if="current.source === 'admin' || current.source === 'invalid'" type="button" class="btn-secondary btn-sm"
            data-testid="delivery-restore" @click="confirmRestore = true">
            {{ t('settings.audio.delivery.restore') }}
          </button>
          <span v-if="saved" role="status" class="text-green-700 dark:text-green-400">{{ t('settings.audio.delivery.saved') }}</span>
        </div>
      </fieldset>
    </form>
    <p v-if="error" role="alert" class="mt-2 text-red-600 dark:text-red-400">{{ t('settings.audio.delivery.errors.' + error) }}</p>
    <button v-if="!current && !busy" class="btn-secondary btn-sm mt-2" @click="request(audioApi.delivery)">
      {{ t('settings.audio.delivery.retry') }}
    </button>
    <ConfirmDialog v-if="confirmRestore" v-model="confirmRestore" :title="t('settings.audio.delivery.restore')"
      :message="current.startup_enabled ? t('settings.audio.delivery.restoreOn') : t('settings.audio.delivery.restoreOff')"
      :confirm-label="t('settings.audio.delivery.restore')" @confirm="request(audioApi.restoreDelivery)" />
  </details>
</template>

<script setup>
import { onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { audioApi } from '@/api/client'
import Badge from '@/components/ui/Badge.vue'
import ConfirmDialog from '@/components/ui/ConfirmDialog.vue'
import HelpButton from '@/components/ui/HelpButton.vue'
import { isAddressCovered, normalizeEntries } from '@/utils/ipAllowlist'

const { t, te } = useI18n()
const { hostname, origin } = window.location
const privateHost = isAddressCovered(hostname, ['10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16'])
const example = hostname.replace(/\.\d+$/, '.0/24')
const current = ref(null)
const enabled = ref(false)
const url = ref('')
const networks = ref('')
const busy = ref(true)
const saved = ref(false)
const error = ref('')
const confirmRestore = ref(false)

function clearNotice() {
  saved.value = false
  error.value = ''
}

async function request(action) {
  clearNotice()
  busy.value = true
  try {
    const { data } = await action()
    saved.value = !!current.value
    current.value = data
    enabled.value = data.enabled
    url.value = data.base_url ?? ''
    networks.value = data.allowed_networks.join('\n')
  } catch (e) {
    const code = e.response?.data?.detail
    error.value = typeof code === 'string' && te('settings.audio.delivery.errors.' + code, 'en')
      ? code : current.value ? 'save' : 'load'
  } finally {
    busy.value = false
  }
}

onMounted(() => request(audioApi.delivery))

function save() {
  request(() => audioApi.saveDelivery({
    enabled: enabled.value,
    base_url: enabled.value ? url.value.trim() || null : null,
    allowed_networks: enabled.value ? normalizeEntries(networks.value) : [],
  }))
}
</script>
