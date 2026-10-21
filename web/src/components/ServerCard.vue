<template>
  <div
    class="rounded-xl px-4 py-3 relative bg-gray-100 dark:bg-gray-800 cursor-pointer"
    @click="$emit('select')"
  >
    <div class="absolute right-4 top-4 group flex flex-col items-end">
      <StatusIndicator
        :status="isOnline(server)"
        class="w-3 h-3"
      />
      <div class="hidden group-hover:block p-2 rounded-xl border text-sm bg-gray-100 z-[9999] mt-1 border-gray-400">
        <div class="flex gap-2">
          <div class="flex items-center gap-1">
            IPv4
            <StatusIndicator
              :status="server.online4 ?? server.online"
              class="w-2 h-2"
            />
          </div>
          <div class="flex items-center gap-1">
            IPv6
            <StatusIndicator
              :status="server.online6 ?? server.online"
              class="w-2 h-2"
            />
          </div>
        </div>
        <div v-if="server.ts">
          最后上报时间<br>
          {{ formatTime(server.ts) }}
        </div>
      </div>
    </div>
    <div class="text-lg flex items-center gap-2">
      <span v-if="isCountryFlagEmoji(location)">
        {{ location }}
      </span>
      <span v-else-if="location" class="text-sm text-gray-500">
        {{ location }}
      </span>
      <img
        v-if="os"
        :src="`/image/os/${os}.svg`" :alt="`${os} os`"
        class="h-4 w-4 inline-block rounded-sm"
      >
      {{ server.alias || server.name }}
    </div>
    <div>
      运行时间
      <span
        :class="{
          'text-red-500': !isOnline(server),
        }"
      >
        {{ isOnline(server) ? uptime : '离线' }}
      </span>
    </div>
    <div v-if="!compactMode" class="flex items-center gap-2">
      负载
      <Bandage v-if="noLoadData">
        无数据
      </Bandage>
      <Bandage v-if="server.load_1 !== null && server.load_1 !== undefined">
        {{ fmtNum(server.load_1, 2) }}
      </Bandage>
      <Bandage v-if="server.load_5 !== null && server.load_5 !== undefined">
        {{ fmtNum(server.load_5, 2) }}
      </Bandage>
      <Bandage v-if="server.load_15 !== null && server.load_15 !== undefined">
        {{ fmtNum(server.load_15, 2) }}
      </Bandage>
    </div>
    <div v-if="server.cpu !== null && server.cpu !== undefined" class="flex items-center gap-2">
      CPU
      <Progress
        :value="server.cpu ?? 0" :max="100"
        :text="`${fmtNum(server.cpu, 1)}%`"
        class="flex-1"
      >
        {{ fmtNum(server.cpu, 1) }}%
      </Progress>
    </div>
    <div v-if="server.memory_total !== null && server.memory_total !== undefined" class="flex items-center gap-2">
      内存
      <Progress
        :value="server.memory_used ?? 0" :max="server.memory_total ?? 0"
        class="flex-1"
      >
        {{ formatBytes(kbToBytes(server.memory_used ?? 0)) }} / {{ formatBytes(kbToBytes(server.memory_total)) }}
      </Progress>
    </div>
    <StatusChart
      v-if="showCpuChart"
      :data="[
        { name: 'CPU', data: formattedCpuHistory, color: '#10B981' },
        { name: '内存', data: formattedMemoryHistory, color: '#6366F1' },
      ]"
    />
    <template v-if="server.disks?.length">
      <div class="flex items-center gap-2">
        存储设备
      </div>
      <div v-for="disk in server.disks" :key="disk.mount" class="flex items-center gap-2">
        <span class="text-sm text-blue-500 font-medium">
          {{ disk.mount }}
          <span class="text-gray-500 font-normal">({{ disk.fs }})</span>
        </span>
        <Progress
          :value="disk.used"
          :max="disk.total"
          class="flex-1"
          :class="{
            'progress-danger': diskUsagePercent(disk) >= 90,
            'progress-warning': diskUsagePercent(disk) >= 70,
            'progress-zfs': diskUsagePercent(disk) < 70,
          }"
        >
          {{ formatBytes(disk.used) }} / {{ formatBytes(disk.total) }}
        </Progress>
      </div>
    </template>
    <div v-if="server.network_rx !== null && server.network_rx !== undefined" class="flex items-center gap-2">
      网络
      <Bandage class="flex items-center">
        <IconDownload class="w-4 h-4" />{{ formatBytes(server.network_rx ?? 0, 1) }}/s
      </Bandage>
      <Bandage class="flex items-center">
        <IconUpload class="w-4 h-4" />{{ formatBytes(server.network_tx ?? 0, 1) }}/s
      </Bandage>
    </div>
    <StatusChart
      v-if="showCpuChart && server.network_rx !== null"
      :data="[
        { name: '上传', data: formattedNetworkUploadHistory, color: '#10B981' },
        { name: '下载', data: formattedNetworkDownloadHistory, color: '#3B82F6' },
      ]"
      :format="formatBytes"
      class="network-chart"
    />
    <!-- vnStat 月流量（唯一“月流量”口径）；与下方“累计流量”（自开机）区分 -->
    <div v-if="server.vnstat" class="flex items-center gap-2">
      月流量
      <Bandage class="flex items-center" :title="`vnStat ${server.vnstat.month} · ${server.vnstat.iface}`">
        <IconDownload class="w-4 h-4" />{{ formatBytes(server.vnstat.rx_bytes, 1) }}
      </Bandage>
      <Bandage class="flex items-center">
        <IconUpload class="w-4 h-4" />{{ formatBytes(server.vnstat.tx_bytes, 1) }}
      </Bandage>
      <span class="text-xs text-gray-500">{{ server.vnstat.month }}</span>
    </div>
    <div v-if="server.network_in !== null && server.network_in !== undefined && !compactMode" class="flex items-center gap-2">
      <span title="自系统启动以来的累计计数（非月流量）">累计流量</span>
      <Bandage class="flex items-center">
        <IconDownload class="w-4 h-4" />{{ formatBytes(server.network_in ?? 0, 1) }}
      </Bandage>
      <Bandage class="flex items-center">
        <IconUpload class="w-4 h-4" />{{ formatBytes(server.network_out ?? 0, 1) }}
      </Bandage>
    </div>
    <div v-if="server.swap_total !== null && server.swap_total !== undefined && server.swap_total > 0 && !compactMode">
      SWAP
      <Bandage>
        {{ formatBytes(kbToBytes(server.swap_used ?? 0)) }} / {{ formatBytes(kbToBytes(server.swap_total)) }}
      </Bandage>
    </div>
    <div
      v-if="!compactMode"
      class="flex gap-1 flex-wrap mt-1"
    >
      <Bandage v-if="server.tcp !== null && server.tcp !== undefined">
        TCP {{ server.tcp }}
      </Bandage>
      <Bandage v-if="server.udp !== null && server.udp !== undefined">
        UDP {{ server.udp }}
      </Bandage>
      <Bandage v-if="server.process !== null && server.process !== undefined">
        进程 {{ server.process }}
      </Bandage>
      <Bandage v-if="server.thread !== null && server.thread !== undefined">
        线程 {{ server.thread }}
      </Bandage>
    </div>
  </div>
</template>

<script setup lang="ts">
// 单一卡片组件：直接消费 API 类型 HostSnapshot（旧 ServerData 适配已删除）。
import type { HistoryWindow, HostSnapshot } from '@/api/types'
import { diskUsagePercent, fmtNum, formatBytes, formatTime, hasLoadData, isCountryFlagEmoji, isOnline, kbToBytes, locationOf, osOf, uptimeOf } from '@/utils'

const props = defineProps<{
  server: HostSnapshot
  compactMode: boolean
  showCpuChart: boolean
  history?: HistoryWindow | null
}>()

defineEmits<{ select: [] }>()

const StatusChart = defineAsyncComponent(() => import('@/components/StatusChart.vue'))

const noLoadData = computed(() => hasLoadData(props.server))
const uptime = computed(() => uptimeOf(props.server))
const location = computed(() => locationOf(props.server))
const os = computed(() => osOf(props.server))

function toPoints(pick: (p: HistoryWindow['points'][number]) => number | null | undefined) {
  return (props.history?.points ?? []).map(p => [p.ts * 1000, pick(p) ?? 0])
}

const formattedCpuHistory = computed(() => toPoints(p => p.cpu_avg))
// 内存以当前快照 memory_total 归一化为 %，与 CPU % 共用同一条 0-100 轴（避免双单位 Y 轴）
const formattedMemoryHistory = computed(() => {
  const total = props.server.memory_total
  if (!total)
    return []
  return toPoints(p => (p.mem_avg != null ? (p.mem_avg / total) * 100 : null))
})
const formattedNetworkUploadHistory = computed(() => toPoints(p => p.net_tx_avg))
const formattedNetworkDownloadHistory = computed(() => toPoints(p => p.net_rx_avg))
</script>

<style scoped>
.progress-zfs :deep(.progress-bar) {
  @apply bg-blue-500;
}

.network-chart {
  @apply mt-2;
}
</style>
