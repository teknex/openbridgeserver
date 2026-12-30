<template>
  <section class="flex flex-col gap-4 max-w-3xl text-sm" data-testid="audio-tab">
    <form class="card p-5 flex flex-col gap-3" @submit.prevent="upload">
      <div class="flex items-center justify-between">
        <h3 class="font-semibold">{{ t('settings.audio.title') }}</h3>
        <HelpButton help-id="settings-audio" />
      </div>
      <p>{{ t('settings.audio.approval') }}</p>
      <p class="text-slate-500 dark:text-slate-400">{{ t('settings.audio.limits') }}</p>
      <div class="flex flex-wrap items-end gap-3">
        <label class="flex-1 min-w-40">
          <span class="label">{{ t('settings.audio.name') }}</span>
          <input v-model="name" required maxlength="120" class="input" :disabled="busy" />
        </label>
        <label class="flex-1 min-w-48">
          <span class="label">{{ t('settings.audio.file') }}</span>
          <input ref="picker" type="file" required accept=".mp3,audio/mpeg" class="input" :disabled="busy" />
        </label>
        <button class="btn-primary" :disabled="busy || !name.trim()">{{ t('settings.audio.upload') }}</button>
      </div>
    </form>
    <AudioDeliverySettings />
    <p class="rounded-lg p-3 bg-amber-500/10 text-amber-800 dark:text-amber-300">
      {{ t('settings.audio.backup') }}
      <a href="?tab=importexport#database-backup" class="underline" @click.prevent="$emit('backup')">
        {{ t('settings.audio.backupLink') }}
      </a>
    </p>
    <p v-if="error" role="alert" class="text-red-600 dark:text-red-400">{{ t('settings.audio.errors.' + error) }}</p>
    <div v-if="catalogue" class="card p-5">
      <div class="flex justify-between items-center gap-3">
        <h3 class="font-semibold">{{ t('settings.audio.recordings') }}</h3>
        <span>{{ t('settings.audio.usage', { used: number(catalogue.used_bytes / 1048576), max: catalogue.max_bytes / 1048576 }) }}</span>
      </div>
      <progress class="w-full h-1.5 my-3 accent-blue-500" :value="catalogue.used_bytes" :max="catalogue.max_bytes" />
      <p v-if="!catalogue.items.length" class="text-slate-500">{{ t('settings.audio.empty') }}</p>
      <ul class="divide-y divide-slate-200 dark:divide-slate-700">
        <li v-for="clip in catalogue.items" :key="clip.media_id" class="py-3 flex flex-wrap items-center gap-3">
          <div class="flex-1 min-w-0 basis-64 break-words">
            <strong>{{ clip.name }}</strong>
            <span class="ml-2 text-slate-500 dark:text-slate-400">
              {{ t('settings.audio.info', { seconds: number(clip.duration), size: number(clip.size / 1024) }) }}
            </span>
            <code class="block text-xs select-all break-all mt-1">{{ clip.media_id }}</code>
          </div>
          <button class="btn-secondary btn-sm" @click="copy(clip.media_id)">
            {{ copied === clip.media_id ? t('settings.audio.copied') : t('settings.audio.copy') }}
          </button>
          <button class="btn-secondary btn-sm" :disabled="busy" @click="preview(clip.media_id)">{{ t('settings.audio.preview') }}</button>
          <button class="btn-danger btn-sm" :disabled="busy" @click="selected = clip">{{ t('common.delete') }}</button>
          <audio v-if="playing === clip.media_id" ref="players" controls class="w-full" />
        </li>
      </ul>
    </div>
    <ConfirmDialog v-if="selected" :model-value="true" :title="t('settings.audio.remove')"
      :message="t('settings.audio.warning', { name: selected.name, id: selected.media_id })"
      :confirm-label="t('common.delete')" @confirm="remove(selected.media_id)" @update:model-value="selected = null" />
  </section>
</template>

<script setup>
import { nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { audioApi } from '@/api/client'
import AudioDeliverySettings from './AudioDeliverySettings.vue'
import ConfirmDialog from '@/components/ui/ConfirmDialog.vue'
import HelpButton from '@/components/ui/HelpButton.vue'
import { copyText } from '@/utils/clipboard'

defineEmits(['backup'])
const { t, locale, te } = useI18n()
const number = value => value.toLocaleString(locale.value, { maximumFractionDigits: 2 })
const catalogue = ref(null)
const picker = ref(null)
const name = ref('')
const busy = ref(false)
const error = ref('')
const copied = ref('')
const selected = ref(null)
const playing = ref('')
const players = ref([])
let player

async function run(action) {
  busy.value = true
  error.value = ''
  try {
    await action()
  } catch (e) {
    const code = e.response?.data?.detail
    error.value = typeof code === 'string' && te('settings.audio.errors.' + code, 'en') ? code : 'failed'
  } finally {
    busy.value = false
  }
}

async function load() {
  const { data } = await audioApi.list()
  if (playing.value && !data.items.some(clip => clip.media_id === playing.value)) stop()
  catalogue.value = data
}

onMounted(() => run(load))

function upload() {
  run(async () => {
    await audioApi.upload(name.value, picker.value.files[0])
    name.value = ''
    if (!picker.value) return
    picker.value.value = ''
    await load()
  })
}

async function copy(id) {
  copied.value = ''
  try {
    await copyText(id)
    copied.value = id
    error.value = ''
  } catch {
    error.value = 'clipboard'
  }
}

function stop() {
  playing.value = ''
  if (player) {
    player.pause()
    URL.revokeObjectURL(player.src)
    player = null
  }
}

onBeforeUnmount(stop)

function preview(id) {
  stop()
  playing.value = id
  run(async () => {
    const { data } = await audioApi.preview(id)
    await nextTick()
    if (playing.value !== id) return
    player = players.value[0]
    player.src = URL.createObjectURL(data)
    await player.play()
  })
}

function remove(id) {
  run(async () => {
    await audioApi.remove(id)
    if (playing.value === id) stop()
    await load()
  })
}
</script>
