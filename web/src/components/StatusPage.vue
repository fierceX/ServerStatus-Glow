<template>
  <section class="max-w-5xl mx-auto space-y-5">
    <div class="rounded-xl bg-gray-100 dark:bg-gray-800 px-5 py-4">
      <h2 class="text-2xl font-bold">
        服务状态
      </h2>
      <p class="text-sm text-gray-500 mt-1">
        <template v-if="data">
          {{ onlineCount }} / {{ data.servers.length }} 在线
          · 更新于 {{ formatTime(data.updated) }}
        </template>
      </p>
    </div>

    <div v-if="activeWindows.length" class="rounded-xl border border-amber-300 bg-amber-50 dark:bg-amber-900/30 px-4 py-3 text-sm">
      <div class="font-medium">
        维护中
      </div>
      <div v-for="w in activeWindows" :key="w.id">
        {{ w.scope }} — {{ w.reason || '维护窗口' }}（{{ formatTime(w.starts_at) }} → {{ formatTime(w.ends_at) }}）
      </div>
    </div>

    <ul class="grid gap-3 sm:grid-cols-2">
      <li
        v-for="s in data?.servers ?? []"
        :key="s.name"
        class="rounded-xl bg-gray-100 dark:bg-gray-800 px-4 py-3 flex items-center gap-3"
      >
        <StatusIndicator :status="s.online" class="w-3 h-3 shrink-0" />
        <div class="min-w-0">
          <div class="font-medium truncate">
            {{ s.alias || s.name }}
          </div>
          <div class="text-xs text-gray-500 truncate">
            {{ locationOf(s) || groupOf(s) || '未分组' }}
          </div>
        </div>
        <div class="ml-auto text-right text-xs text-gray-500">
          <div>CPU {{ fmtNum(s.cpu, 1) }}%</div>
          <div>{{ s.ts ? formatTime(s.ts) : '无数据' }}</div>
        </div>
      </li>
    </ul>
    <div v-if="data && !data.servers.length" class="text-gray-500 text-sm">
      暂无主机
    </div>

    <div>
      <h3 class="text-lg font-bold">
        最近事故
      </h3>
      <ul class="mt-2 space-y-1 text-sm">
        <li v-for="i in recentIncidents" :key="i.id" class="flex gap-2 items-center border-t border-gray-200 dark:border-gray-700 py-1">
          <span class="font-medium">{{ i.host_name }}</span>
          <span class="text-gray-500">{{ i.kind }} · {{ i.severity }}</span>
          <span class="ml-auto text-xs text-gray-500">{{ formatTime(i.started_at) }}</span>
        </li>
      </ul>
      <div v-if="!recentIncidents.length" class="text-sm text-gray-500">
        暂无事故
      </div>
    </div>
  </section>
</template>

<script setup lang="ts">
import { alertsApi, statusApi } from '@/api/endpoints'
import type { Incident, StatusResponse, TimeWindow } from '@/api/types'
import { fmtNum, formatTime, locationOf } from '@/utils'
import { usePolling } from '@/composables/usePolling'

const { data } = usePolling<StatusResponse>(() => statusApi.snapshot(), 3000)
const { data: incidents } = usePolling<Incident[]>(() => alertsApi.incidents(undefined, 20), 10_000)
const { data: maintenance } = usePolling<TimeWindow[]>(() => alertsApi.maintenance(), 30_000)

const onlineCount = computed(() => (data.value?.servers ?? []).filter(s => s.online).length)
const activeWindows = computed(() => maintenance.value ?? [])
const recentIncidents = computed(() => incidents.value ?? [])

function groupOf(s: { group_id: string }) {
  return s.group_id
}
</script>
