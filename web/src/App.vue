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
                :class="{ '!bg-gray-300 !text-black': settings.layout === 'flex' }"
                @click="settings.layout = 'flex'"
              >
                <IconLayoutFlex class="w-5 h-5" />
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
  <Transition name="popup-bottom">
    <div
      v-if="servers.length"
      :class="{
        'grid gap-x-4 gap-y-3': settings.layout === 'grid',
        'flex flex-wrap gap-x-4 gap-y-3': settings.layout === 'flex',
        'flex flex-col gap-y-3': settings.layout === 'list',
      }"
      :style="{
        gridTemplateColumns: `repeat(${serverCardCount}, minmax(0, 1fr))`,
      }"
    >
      <template v-if="settings.layout === 'grid' || settings.layout === 'flex'">
        <ServerCard
          v-for="server in servers"
          :key="server.name"
          :server="server"
          :server-history="historyByHost.get(server.name)"
          :compact-mode="settings.compactMode"
          :show-cpu-chart="settings.showCpuChart"
          :class="{
            'col-span-1': settings.layout === 'grid',
            'flex-1 min-w-[300px]': settings.layout === 'flex',
          }"
        />
      </template>
      <template v-if="settings.layout === 'list'">
        <ServerItem
          v-for="server in servers"
          :key="server.name"
          :server="server"
          :compact-mode="settings.compactMode"
          class="col-span-1"
        />
      </template>
    </div>
  </Transition>
  <div class="h-16" />
</template>

<script setup lang="ts">
// 组件只关心展示；请求全部经 api/ 层 + usePolling（设计 §8.3：删除死代码）。
import { useLocalStorage, useWindowSize } from '@vueuse/core'
import { historyApi, statusApi } from './api/endpoints'
import { usePolling } from './composables/usePolling'
import type { HistoryPoint, HostSnapshot } from './api/types'
import type { ServerData } from './types'

const CARD_WIDTH = 350
const POLL_INTERVAL_MS = 2000

const { width: WindowWidth } = useWindowSize()

const settings = useLocalStorage('ssglow-settings', {
  layout: 'grid',
  compactMode: false,
  showCpuChart: false,
  cpuChartHistoryKeep: 300,
  historyTimeRange: '10m',
}, {
  mergeDefaults: true,
})

const showSettingPanel = ref(false)
const serverCardCount = computed(() => Math.floor(WindowWidth.value / CARD_WIDTH) || 1)

// 实时快照（usePolling）
const { data, loading, error } = usePolling(() => statusApi.snapshot(), POLL_INTERVAL_MS)

// 历史（按 host 索引；时间范围切换时刷新）
const historyByHost = ref(new Map<string, { cpu_history: Array<{ timestamp: number, value: number }>, memory_history: Array<{ timestamp: number, value: number }>, network_in_history: Array<{ timestamp: number, value: number }>, network_out_history: Array<{ timestamp: number, value: number }> }>())

const rangeSecs: Record<string, number> = {
  '10m': 600,
  '1h': 3600,
  '8h': 28800,
  '12h': 43200,
  '24h': 86400,
}

async function refreshHistory() {
  const secs = rangeSecs[settings.value.historyTimeRange] ?? 600
  const end = Math.floor(Date.now() / 1000)
  const start = end - secs
  const map = new Map<string, typeof historyByHost.value extends Map<string, infer V> ? V : never>()
  const hosts = (data.value?.servers ?? []).map(s => s.name)
  await Promise.all(hosts.map(async (host) => {
    try {
      const win = await historyApi.get({ host, start, end, granularity: 60 })
      map.set(host, toHistoryView(win.points))
    }
    catch {
      map.set(host, toHistoryView([]))
    }
  }))
  historyByHost.value = map
}

function toHistoryView(points: HistoryPoint[]) {
  return {
    cpu_history: points.map(p => ({ timestamp: p.ts, value: p.cpu_avg ?? 0 })),
    memory_history: points.map(p => ({ timestamp: p.ts, value: p.mem_avg ?? 0 })),
    network_in_history: points.map(p => ({ timestamp: p.ts, value: p.net_rx_avg ?? 0 })),
    network_out_history: points.map(p => ({ timestamp: p.ts, value: p.net_tx_avg ?? 0 })),
  }
}

// 快照 → 展示模型适配（组件仍在用旧字段名；类型收敛在 M5 前端重构）
const servers = computed<ServerData[]>(() =>
  (data.value?.servers ?? []).map(toServerData),
)

function toServerData(s: HostSnapshot): ServerData {
  const meta = (s.meta ?? {}) as Record<string, unknown>
  const labels = (meta.labels ?? {}) as Record<string, string>
  const labelStr = Object.entries(labels).map(([k, v]) => `${k}=${v}`).join(';')
  const boot = s.sys_info?.boot_time
  const uptime = boot ? formatUptime(Math.floor(Date.now() / 1000) - boot) : '未知'
  return {
    name: s.name,
    alias: s.alias || s.name,
    type: String(meta.type ?? ''),
    location: String(meta.location ?? ''),
    notify: true,
    vnstat: false,
    online4: s.online4 ?? s.online,
    online6: s.online6 ?? s.online,
    uptime,
    load: s.load_1 ?? 0,
    load_1: s.load_1 ?? 0,
    load_5: s.load_5 ?? 0,
    load_15: s.load_15 ?? 0,
    tcp_count: s.tcp ?? 0,
    udp_count: s.udp ?? 0,
    process_count: s.process ?? 0,
    thread_count: s.thread ?? 0,
    network_rx: s.network_rx ?? 0,
    network_tx: s.network_tx ?? 0,
    network_in: s.network_in ?? 0,
    network_out: s.network_out ?? 0,
    last_network_in: s.network_in ?? 0,
    last_network_out: s.network_out ?? 0,
    cpu: s.cpu ?? 0,
    memory_total: s.memory_total ?? 0,
    memory_used: s.memory_used ?? 0,
    swap_total: s.swap_total ?? 0,
    swap_used: s.swap_used ?? 0,
    hdd_total: s.disks.reduce((a, d) => a + d.total, 0),
    hdd_used: s.disks.reduce((a, d) => a + d.used, 0),
    labels: labelStr,
    weight: 0,
    latest_ts: s.last_seen_ts ?? s.ts ?? 0,
    si: false,
    disks: s.disks.map(d => ({
      name: d.mount,
      mount_point: d.mount,
      file_system: d.fs,
      total: d.total,
      used: d.used,
      free: d.free,
    })),
  }
}

function formatUptime(secs: number) {
  const d = Math.floor(secs / 86400)
  const h = Math.floor((secs % 86400) / 3600)
  const m = Math.floor((secs % 3600) / 60)
  if (d > 0)
    return `${d}d${h}h`
  if (h > 0)
    return `${h}h${m}m`
  return `${m}m`
}

onMounted(() => {
  void refreshHistory()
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
