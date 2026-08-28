<template>
  <div class="absolute right-3 sm:right-6 top-4 flex flex-col items-end">
    <button @click.stop="showSettingPanel = !showSettingPanel">
      <IconSettings class="text-gray-500 hover:text-black w-6 h-6 transition-colors" />
    </button>
    <Transition name="popup-right">
      <div
        v-show="showSettingPanel"
        class="setting-panel border shadow-md rounded-lg px-4 py-3 z-50 bg-white mt-2 min-w-[200px]"
      >
        <h2 class="font-bold text-lg">
          设置
        </h2>
        <div class="flex flex-col gap-1">
          <SettingItem title="布局模式">
            <div class="rounded-lg overflow-hidden border h-[30px]">
              <button
                class="p-1 hover:bg-gray-200 text-gray-500 transition-colors"
                :class="{ '!bg-gray-300 !text-black': settings.layout === 'grid' }"
                @click="settings.layout = 'grid'"
              >
                <IconLayoutGrid class="w-5 h-5" />
              </button>
              <button
                class="p-1 hover:bg-gray-200 text-gray-500 transition-colors"
                :class="{ '!bg-gray-300 !text-black': settings.layout === 'list' }"
                @click="settings.layout = 'list'"
              >
                <IconLayoutList class="w-5 h-5" />
              </button>
            </div>
          </SettingItem>
          <SettingItem title="精简显示">
            <Switch v-model="settings.compactMode" />
          </SettingItem>
          <SettingItem title="趋势图">
            <Switch v-model="settings.showCpuChart" />
          </SettingItem>
          <SettingItem v-show="settings.showCpuChart" title="查看时间">
            <select v-model="settings.historyTimeRange" @change="refreshHistory">
              <option value="10m">
                实时（10分钟）
              </option>
              <option value="1h">
                近1小时
              </option>
              <option value="8h">
                近8小时
              </option>
              <option value="12h">
                近12小时
              </option>
              <option value="24h">
                近24小时
              </option>
            </select>
          </SettingItem>
        </div>
      </div>
    </Transition>
  </div>
  <div v-if="loading" class="w-fit mx-auto my-2 rounded-lg bg-gray-100 px-4 py-2">
    加载中
  </div>
  <div v-if="error" class="w-fit mx-auto my-2 rounded-lg bg-gray-100 px-4 py-2">
    数据加载失败，请尝试刷新页面或检查 ServerStatus 服务端状态
  </div>
  <ErrorBoundary>
    <Transition name="popup-bottom">
      <div
        v-if="servers.length"
        :class="{
          'grid gap-x-4 gap-y-3': settings.layout === 'grid',
          'flex flex-col gap-y-3': settings.layout === 'list',
        }"
        :style="{
          gridTemplateColumns: `repeat(${serverCardCount}, minmax(0, 1fr))`,
        }"
      >
        <ServerCard
          v-for="server in servers"
          :key="server.name"
          :server="server"
          :history="historyByHost.get(server.name) ?? null"
          :compact-mode="settings.compactMode"
          :show-cpu-chart="settings.showCpuChart"
        />
      </div>
    </Transition>
  </ErrorBoundary>
  <div class="h-16" />
</template>

<script setup lang="ts">
// 展示层：单一卡片 ServerCard（grid/list 两种布局）+ usePolling + 类型化 api 层。
import { onBeforeUnmount } from 'vue'
import { useLocalStorage, useWindowSize } from '@vueuse/core'
import { historyApi, statusApi } from './api/endpoints'
import { usePolling } from './composables/usePolling'
import type { HistoryWindow, HostSnapshot } from './api/types'
import ErrorBoundary from './components/ErrorBoundary.vue'
import ServerCard from './components/ServerCard.vue'

const CARD_WIDTH = 350
const POLL_INTERVAL_MS = 2000

const { width: WindowWidth } = useWindowSize()

const settings = useLocalStorage('ssglow-settings', {
  layout: 'grid',
  compactMode: false,
  showCpuChart: false,
  historyTimeRange: '10m',
}, {
  mergeDefaults: true,
})

const showSettingPanel = ref(false)
const serverCardCount = computed(() => Math.floor(WindowWidth.value / CARD_WIDTH) || 1)

const { data, loading, error, start } = usePolling(() => statusApi.snapshot(), POLL_INTERVAL_MS)

const servers = computed<HostSnapshot[]>(() => data.value?.servers ?? [])

const historyByHost = ref(new Map<string, HistoryWindow>())

const rangeSecs: Record<string, { secs: number; granularity: number | null }> = {
  '10m': { secs: 600, granularity: 1 }, // Raw：5s 采集≈120 点，实时曲线
  '1h': { secs: 3600, granularity: 300 },
  '8h': { secs: 28800, granularity: 1800 },
  '12h': { secs: 43200, granularity: 3600 },
  '24h': { secs: 86400, granularity: 3600 },
}

async function refreshHistory() {
  const cfg = rangeSecs[settings.value.historyTimeRange] ?? rangeSecs['10m']
  const end = Math.floor(Date.now() / 1000)
  const start = end - cfg.secs
  const map = new Map<string, HistoryWindow>()
  await Promise.all(
    servers.value.map(async (server) => {
      try {
        map.set(server.name, await historyApi.get({
          host: server.name,
          start,
          end,
          granularity: cfg.granularity ?? undefined,
          limit: 800,
        }))
      }
      catch {
        map.set(server.name, { granularity: cfg.granularity ?? 1, points: [], host: server.name })
      }
    }),
  )
  historyByHost.value = map
}

let historyTimer: ReturnType<typeof setInterval> | undefined

// 历史曲线刷新频率：实时(10m, Raw) 5s；其他范围 30s；切换范围时按档位重启
function scheduleHistoryTimer() {
  if (historyTimer)
    clearInterval(historyTimer)
  const ms = settings.value.historyTimeRange === '10m' ? 5000 : 30_000
  historyTimer = setInterval(() => {
    if (servers.value.length > 0)
      refreshHistory().catch(() => {})
  }, ms)
}

watch(() => settings.value.historyTimeRange, () => {
  refreshHistory().catch(() => {})
  scheduleHistoryTimer()
})

onMounted(() => {
  start()
  scheduleHistoryTimer()
})

onBeforeUnmount(() => {
  if (historyTimer)
    clearInterval(historyTimer)
})

watch(() => servers.value.length, (n) => {
  if (n > 0)
    refreshHistory().catch(() => {})
})
</script>

<style>
.popup-bottom-enter-active,
.popup-bottom-leave-active {
  transition: all 0.3s ease;
}

.popup-bottom-enter-from,
.popup-bottom-leave-to {
  opacity: 0;
  transform: translateY(10px);
}

.popup-right-enter-active,
.popup-right-leave-active {
  transition: all 0.3s cubic-bezier(0.34, 1.56, 0.64, 1);
}

.popup-right-enter-from,
.popup-right-leave-to {
  opacity: 0;
  transform: translate(10px, -10px) scale(0.9);
}
</style>
