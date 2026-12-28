<template>
  <section class="space-y-4">
    <div class="flex flex-wrap gap-2 items-center text-sm">
      <select v-model="host" class="rounded border px-2 py-1 dark:bg-gray-900">
        <option value="">
          选择主机
        </option>
        <option v-for="s in servers" :key="s.name" :value="s.name">
          {{ s.alias || s.name }}
        </option>
      </select>
      <select v-model="range" class="rounded border px-2 py-1 dark:bg-gray-900">
        <option value="day">
          近 24 小时
        </option>
        <option value="month">
          近 30 天
        </option>
        <option value="year">
          近 365 天
        </option>
      </select>
      <button class="rounded border px-3 py-1" @click="reload">
        刷新
      </button>
    </div>

    <div v-if="!host" class="text-sm text-gray-500">
      请选择主机查看可用性报表与历史数据
    </div>

    <template v-else>
      <div v-if="loading" class="text-sm text-gray-500">
        加载中…
      </div>
      <div v-if="error" class="text-sm text-red-500">
        {{ error }}
      </div>

      <div v-if="report" class="grid gap-2 grid-cols-2 sm:grid-cols-4 lg:grid-cols-7 text-sm">
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            可用率
          </div>
          <div class="font-bold">
            {{ (report.ratio * 100).toFixed(2) }}%
          </div>
        </div>
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            应有 bucket
          </div>
          <div class="font-bold">
            {{ report.total_buckets }}
          </div>
        </div>
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            在线 bucket
          </div>
          <div class="font-bold">
            {{ report.up_buckets }}
          </div>
        </div>
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            事故数
          </div>
          <div class="font-bold">
            {{ report.incident_count }}
          </div>
        </div>
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            MTTR
          </div>
          <div class="font-bold">
            {{ report.mttr_secs != null ? `${fmtNum(report.mttr_secs, 0)}s` : '—' }}
          </div>
        </div>
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            MTBF
          </div>
          <div class="font-bold">
            {{ report.mtbf_secs != null ? `${fmtNum(report.mtbf_secs, 0)}s` : '—' }}
          </div>
        </div>
        <div class="rounded border border-gray-200 dark:border-gray-700 p-2">
          <div class="text-xs text-gray-500">
            停机时长
          </div>
          <div class="font-bold">
            {{ report.downtime_secs }}s
          </div>
        </div>
      </div>

      <div class="flex flex-wrap gap-2 text-xs items-center">
        <span class="text-gray-500">CSV 导出（近 24h）：</span>
        <a
          v-for="k in exportKinds"
          :key="k"
          class="underline"
          :href="exportUrl(k)"
          target="_blank"
          rel="noopener"
        >
          {{ k }}
        </a>
      </div>

      <div class="space-y-2">
        <div class="flex items-center gap-2">
          <h3 class="font-bold">
            历史点（近 24h）
          </h3>
          <span class="text-xs text-gray-500">{{ points.length }} 条</span>
        </div>
        <div v-if="historyLoading" class="text-sm text-gray-500">
          历史数据加载中…
        </div>
        <div v-else-if="!points.length" class="text-sm text-gray-500">
          暂无历史数据（等待采集或聚合）
        </div>
        <div v-else class="overflow-auto max-h-[480px]">
          <table class="w-full text-xs">
            <thead class="text-left text-gray-500 sticky top-0 bg-white dark:bg-gray-900">
              <tr>
                <th>时间</th>
                <th>CPU avg</th>
                <th>CPU max</th>
                <th>内存 avg</th>
                <th>上行增量</th>
                <th>下行增量</th>
                <th>在线率</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="p in points" :key="`${p.ts}-${p.host}`" class="border-t border-gray-200 dark:border-gray-700">
                <td>{{ formatTime(p.ts) }}</td>
                <td>{{ fmtNum(p.cpu_avg, 1) }}</td>
                <td>{{ fmtNum(p.cpu_max, 1) }}</td>
                <td>{{ p.mem_avg != null ? formatBytes(p.mem_avg) : '—' }}</td>
                <td>{{ p.net_out_delta != null ? formatBytes(Math.round(p.net_out_delta)) : '—' }}</td>
                <td>{{ p.net_in_delta != null ? formatBytes(Math.round(p.net_in_delta)) : '—' }}</td>
                <td>{{ p.online_ratio != null ? `${(p.online_ratio * 100).toFixed(0)}%` : '—' }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <button
          v-if="nextCursor != null"
          class="rounded border px-3 py-1 text-sm"
          :disabled="loadingMore"
          @click="loadMore"
        >
          {{ loadingMore ? '加载中…' : '加载更多' }}
        </button>
      </div>
    </template>
  </section>
</template>

<script setup lang="ts">
import { alertsApi, historyApi, statusApi } from '@/api/endpoints'
import type { HistoryPoint, HostSnapshot, UptimeReport } from '@/api/types'
import { fmtNum, formatBytes, formatTime } from '@/utils'

const servers = ref<HostSnapshot[]>([])
const host = ref('')
const range = ref<'day' | 'month' | 'year'>('day')
const report = ref<UptimeReport | null>(null)
const points = ref<HistoryPoint[]>([])
const nextCursor = ref<number | null>(null)
const loading = ref(false)
const historyLoading = ref(false)
const loadingMore = ref(false)
const error = ref('')

const exportKinds = ['history', 'disks', 'net_quality', 'custom']

function exportUrl(kind: string) {
  const end = Math.floor(Date.now() / 1000)
  const start = end - 86400
  const q = new URLSearchParams({
    host: host.value,
    start: String(start),
    end: String(end),
    kind,
    format: 'csv',
  })
  return `/api/v1/export?${q.toString()}`
}

async function loadHistory(reset: boolean) {
  if (!host.value)
    return
  if (reset) {
    historyLoading.value = true
    points.value = []
    nextCursor.value = null
  }
  else {
    loadingMore.value = true
  }
  try {
    const end = Math.floor(Date.now() / 1000)
    const start = end - 86400
    const w = await historyApi.get({
      host: host.value,
      start,
      end,
      limit: 100,
      cursor: reset ? undefined : nextCursor.value ?? undefined,
    })
    points.value = reset ? w.points : [...points.value, ...w.points]
    nextCursor.value = w.next_cursor ?? null
  }
  catch (e) {
    error.value = (e as Error).message
  }
  finally {
    historyLoading.value = false
    loadingMore.value = false
  }
}

async function reload() {
  if (!host.value)
    return
  loading.value = true
  error.value = ''
  try {
    const [r] = await Promise.all([
      alertsApi.uptime(host.value, range.value),
      loadHistory(true),
    ])
    report.value = r
  }
  catch (e) {
    error.value = (e as Error).message
  }
  finally {
    loading.value = false
  }
}

async function loadMore() {
  error.value = ''
  await loadHistory(false)
}

onMounted(async () => {
  try {
    const snap = await statusApi.snapshot()
    servers.value = snap.servers
    if (servers.value.length)
      host.value = servers.value[0].name
  }
  catch (e) {
    error.value = (e as Error).message
  }
})

watch(host, () => {
  report.value = null
  reload()
})
watch(range, () => reload())
</script>
