<template>
  <div class="max-w-[1600px] mx-auto">
    <header class="flex flex-wrap items-center gap-3 py-3">
      <h1 class="text-2xl font-bold">
        ServerStatus
      </h1>
      <nav class="flex gap-1">
        <button
          v-for="t in routes" :key="t.id"
          class="rounded px-3 py-1 text-sm"
          :class="route === t.id ? 'bg-black text-white dark:bg-white dark:text-black' : 'hover:bg-gray-100 dark:hover:bg-gray-800'"
          @click="go(t.id)"
        >
          {{ t.label }}
        </button>
      </nav>
      <div class="ml-auto flex items-center gap-2">
        <input
          v-model="search"
          class="rounded border px-2 py-1 text-sm dark:bg-gray-900"
          placeholder="搜索主机 / 标签"
        >
        <select v-model="groupFilter" class="rounded border px-2 py-1 text-sm dark:bg-gray-900">
          <option value="">
            全部分组
          </option>
          <option v-for="g in groups" :key="g" :value="g">
            {{ g }}
          </option>
        </select>
        <button class="text-sm underline" @click="toggleDark">
          {{ settings.dark ? '浅色' : '深色' }}
        </button>
        <button @click.stop="showSettingPanel = !showSettingPanel">
          <IconSettings class="text-gray-500 hover:text-black dark:hover:text-white w-6 h-6 transition-colors" />
        </button>
      </div>
    </header>

    <Transition name="popup-right">
      <div
        v-show="showSettingPanel"
        class="absolute right-3 sm:right-6 top-14 setting-panel border shadow-md rounded-lg px-4 py-3 z-50 bg-white dark:bg-gray-800 dark:border-gray-700 mt-2 min-w-[220px]"
      >
        <h2 class="font-bold text-lg">
          设置
        </h2>
        <div class="flex flex-col gap-1">
          <SettingItem title="布局模式">
            <div class="rounded-lg overflow-hidden border h-[30px] dark:border-gray-600">
              <button
                class="p-1 hover:bg-gray-200 dark:hover:bg-gray-700 text-gray-500 transition-colors"
                :class="{ '!bg-gray-300 !text-black': settings.layout === 'grid' }"
                @click="settings.layout = 'grid'"
              >
                <IconLayoutGrid class="w-5 h-5" />
              </button>
              <button
                class="p-1 hover:bg-gray-200 dark:hover:bg-gray-700 text-gray-500 transition-colors"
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
            <select v-model="settings.historyTimeRange" class="dark:bg-gray-900">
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

    <div v-if="loading" class="w-fit mx-auto my-2 rounded-lg bg-gray-100 dark:bg-gray-800 px-4 py-2">
      加载中
    </div>
    <div v-if="error" class="w-fit mx-auto my-2 rounded-lg bg-gray-100 dark:bg-gray-800 px-4 py-2">
      数据加载失败，请尝试刷新页面或检查服务端状态
    </div>

    <AlertsPanel v-if="route === 'alerts'" />
    <StatusPage v-else-if="route === 'status'" />
    <ReportsPanel v-else-if="route === 'reports'" />
    <AdminPanel v-else-if="route === 'admin'" />
    <ErrorBoundary v-else>
      <Transition name="popup-bottom">
        <div
          v-if="filteredServers.length"
          :class="{
            'grid gap-x-4 gap-y-3': settings.layout === 'grid',
            'flex flex-col gap-y-3': settings.layout === 'list',
          }"
          :style="{
            gridTemplateColumns: `repeat(${serverCardCount}, minmax(0, 1fr))`,
          }"
        >
          <ServerCard
            v-for="server in filteredServers"
            :key="server.name"
            :server="server"
            :history="historyByHost.get(server.name) ?? null"
            :compact-mode="settings.compactMode"
            :show-cpu-chart="settings.showCpuChart"
            @select="selected = server"
          />
        </div>
        <div v-else class="text-center text-gray-500 py-10">
          没有匹配的主机
        </div>
      </Transition>
    </ErrorBoundary>

    <div class="h-16" />

    <!-- 主机详情抽屉 -->
    <Transition name="popup-bottom">
      <div
        v-if="selected"
        class="fixed inset-x-0 bottom-0 max-h-[70vh] overflow-auto bg-white dark:bg-gray-900 border-t shadow-2xl p-4 z-[60]"
      >
        <div class="flex items-center gap-3">
          <h2 class="text-xl font-bold">
            {{ selected.alias || selected.name }}
          </h2>
          <StatusIndicator :status="selected.online" class="w-3 h-3" />
          <span class="text-sm text-gray-500">{{ selected.name }}</span>
          <button class="ml-auto text-sm underline" @click="selected = null">
            关闭
          </button>
        </div>
        <div class="grid gap-4 md:grid-cols-2 mt-3 text-sm">
          <div class="space-y-1">
            <div v-if="selected.sys_info">
              <div>系统：{{ selected.sys_info.os_release }}（{{ selected.sys_info.os_arch }}）</div>
              <div>内核：{{ selected.sys_info.kernel_version }}</div>
              <div>CPU：{{ selected.sys_info.cpu_brand }} × {{ selected.sys_info.cpu_num }}</div>
              <div>运行时长：{{ uptimeOf(selected) }}</div>
            </div>
            <div>最后上报：{{ selected.ts ? formatTime(selected.ts) : '—' }}</div>
            <div>负载：{{ fmtNum(selected.load_1, 2) }} / {{ fmtNum(selected.load_5, 2) }} / {{ fmtNum(selected.load_15, 2) }}</div>
            <div>网络：↓{{ formatBytes(selected.network_rx ?? 0, 1) }}/s ↑{{ formatBytes(selected.network_tx ?? 0, 1) }}/s</div>
            <div v-if="selected.vnstat">
              月流量（vnStat 计量周期<span class="text-gray-500"> · {{ selected.vnstat.iface }}</span>）：
              ↓{{ formatBytes(selected.vnstat.rx_bytes, 1) }} ↑{{ formatBytes(selected.vnstat.tx_bytes, 1) }}
            </div>
            <div class="text-xs text-gray-500">
              累计流量（自开机）：↓{{ formatBytes(selected.network_in ?? 0, 1) }} ↑{{ formatBytes(selected.network_out ?? 0, 1) }}
            </div>
            <div>T/U/P/T：{{ selected.tcp ?? '—' }} / {{ selected.udp ?? '—' }} / {{ selected.process ?? '—' }} / {{ selected.thread ?? '—' }}</div>
            <div class="flex flex-wrap gap-1 pt-1">
              <Bandage v-for="(v, k) in labelsOf(selected)" :key="k">
                {{ k }}={{ v }}
              </Bandage>
            </div>
          </div>
          <div class="space-y-2">
            <div v-for="d in selected.disks" :key="d.mount">
              {{ d.mount }}（{{ d.fs }}） {{ formatBytes(d.used) }} / {{ formatBytes(d.total) }}
            </div>
            <div v-for="n in selected.net_quality" :key="n.carrier" class="text-xs text-gray-500">
              {{ n.carrier }}：{{ fmtNum(n.latency_ms, 0) }}ms / 丢包 {{ fmtNum(n.loss_rate, 1) }}%
            </div>
            <StatusChart
              v-if="historyByHost.get(selected.name)?.points.length"
              :data="[{ name: 'CPU', data: detailCpu, color: '#10B981' }]"
            />
          </div>
        </div>
      </div>
    </Transition>
  </div>
</template>

<script setup lang="ts">
import { onBeforeUnmount } from 'vue'
import { useLocalStorage, useWindowSize } from '@vueuse/core'
import { historyApi, statusApi } from '@/api/endpoints'
import { usePolling } from '@/composables/usePolling'
import type { HistoryWindow, HostSnapshot } from '@/api/types'
import AlertsPanel from '@/components/AlertsPanel.vue'
import AdminPanel from '@/components/AdminPanel.vue'
import ErrorBoundary from '@/components/ErrorBoundary.vue'
import ReportsPanel from '@/components/ReportsPanel.vue'
import ServerCard from '@/components/ServerCard.vue'
import StatusPage from '@/components/StatusPage.vue'
import { fmtNum, formatBytes, formatTime, labelsOf, uptimeOf } from '@/utils'

const CARD_WIDTH = 350
const POLL_INTERVAL_MS = 2000

const { width: WindowWidth } = useWindowSize()

const settings = useLocalStorage('ssglow-settings', {
  layout: 'grid',
  compactMode: false,
  showCpuChart: false,
  historyTimeRange: '10m',
  dark: false,
}, { mergeDefaults: true })

const showSettingPanel = ref(false)
const serverCardCount = computed(() => Math.floor(WindowWidth.value / CARD_WIDTH) || 1)

const routes = [
  { id: 'dashboard', label: '仪表盘' },
  { id: 'alerts', label: '告警' },
  { id: 'status', label: '状态页' },
  { id: 'reports', label: '报表' },
  { id: 'admin', label: '管理' },
] as const
type RouteId = (typeof routes)[number]['id']
const route = ref<RouteId>(routeFromHash())
const search = ref('')
const groupFilter = ref('')
const selected = ref<HostSnapshot | null>(null)

function routeFromHash(): RouteId {
  const h = window.location.hash.replace(/^#/, '').split('/')[0]
  return (routes.some(r => r.id === h) ? h : 'dashboard') as RouteId
}

function go(id: RouteId) {
  route.value = id
  window.location.hash = id === 'dashboard' ? '' : `#${id}`
}

function onHash() {
  route.value = routeFromHash()
}

function toggleDark() {
  settings.value.dark = !settings.value.dark
}

watch(() => settings.value.dark, (dark) => {
  document.documentElement.classList.toggle('dark', dark)
}, { immediate: true })

const { data, loading, error, start } = usePolling(() => statusApi.snapshot(), POLL_INTERVAL_MS)

const servers = computed<HostSnapshot[]>(() => data.value?.servers ?? [])

const groups = computed(() => Array.from(new Set(servers.value.map(s => s.group_id).filter(Boolean))))

const filteredServers = computed(() => {
  const q = search.value.trim().toLowerCase()
  return servers.value.filter((s) => {
    if (groupFilter.value && s.group_id !== groupFilter.value)
      return false
    if (!q)
      return true
    const labels = labelsOf(s)
    const hay = [s.name, s.alias, s.group_id, ...Object.values(labels)].join(' ').toLowerCase()
    return hay.includes(q)
  })
})

const historyByHost = ref(new Map<string, HistoryWindow>())

const rangeSecs: Record<string, { secs: number; granularity: number | null }> = {
  '10m': { secs: 600, granularity: 1 },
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

const detailCpu = computed(() => {
  const name = selected.value?.name
  if (!name)
    return []
  return (historyByHost.value.get(name)?.points ?? []).map(p => [p.ts * 1000, p.cpu_avg ?? 0])
})

let historyTimer: ReturnType<typeof setInterval> | undefined

function scheduleHistoryTimer() {
  if (historyTimer)
    clearInterval(historyTimer)
  const ms = settings.value.historyTimeRange === '10m' ? 5000 : 30_000
  historyTimer = setInterval(() => {
    if (servers.value.length > 0 && (settings.value.showCpuChart || selected.value))
      refreshHistory().catch(() => {})
  }, ms)
}

watch(() => settings.value.historyTimeRange, () => {
  refreshHistory().catch(() => {})
  scheduleHistoryTimer()
})

onMounted(() => {
  start()
  window.addEventListener('hashchange', onHash)
  scheduleHistoryTimer()
})

onBeforeUnmount(() => {
  if (historyTimer)
    clearInterval(historyTimer)
  window.removeEventListener('hashchange', onHash)
})

watch(() => servers.value.length, (n) => {
  if (n > 0 && settings.value.showCpuChart)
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
