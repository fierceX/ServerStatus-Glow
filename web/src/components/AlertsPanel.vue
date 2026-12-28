<template>
  <section class="space-y-5">
    <div>
      <h2 class="text-lg font-bold">
        当前告警（firing） <span class="text-sm font-normal text-gray-500">{{ data?.alerts.length ?? 0 }}</span>
      </h2>
      <div v-if="loading && !data" class="text-sm text-gray-500">
        加载中…
      </div>
      <div v-if="error" class="text-red-500 text-sm">
        加载失败
      </div>
      <table v-if="data?.alerts.length" class="w-full text-sm mt-2">
        <thead class="text-left text-gray-500">
          <tr><th>规则</th><th>主机</th><th>值</th><th>触发时间</th><th>最近通知</th></tr>
        </thead>
        <tbody>
          <tr v-for="a in data.alerts" :key="`${a.rule_id}-${a.host_id}-${a.host_name}`" class="border-t border-gray-200 dark:border-gray-700">
            <td class="py-1">
              {{ a.rule_name }} <span class="text-xs text-gray-500">{{ a.phase }}</span>
            </td>
            <td>{{ a.host_name }}</td>
            <td>{{ fmtNum(a.last_value, 1) }}</td>
            <td>{{ a.fired_at ? formatTime(a.fired_at) : '—' }}</td>
            <td class="text-xs text-gray-500">
              {{ a.last_notified_at ? formatTime(a.last_notified_at) : '—' }}
            </td>
          </tr>
        </tbody>
      </table>
      <div v-else-if="data" class="text-sm text-gray-500">
        无 firing 告警
      </div>
    </div>

    <div>
      <h2 class="text-lg font-bold">
        事故时间线
      </h2>
      <ul class="mt-2 space-y-1 text-sm">
        <li
          v-for="i in data?.incidents ?? []"
          :key="i.id"
          class="flex gap-2 items-center border-t border-gray-200 dark:border-gray-700 py-1 cursor-pointer hover:bg-gray-50 dark:hover:bg-gray-800"
          @click="selectedIncident = i"
        >
          <StatusIndicator :status="!i.ended_at" class="w-2 h-2 shrink-0" />
          <span class="font-medium">{{ i.host_name }}</span>
          <span class="text-gray-500">{{ i.kind }} · {{ i.severity }}</span>
          <span class="ml-auto text-xs text-gray-500">
            {{ formatTime(i.started_at) }}
            <template v-if="i.ended_at"> → {{ formatTime(i.ended_at) }}</template>
          </span>
        </li>
      </ul>
      <div v-if="selectedIncident" class="mt-2 rounded border border-gray-200 dark:border-gray-700 p-2 text-xs bg-gray-50 dark:bg-gray-800 space-y-1">
        <div class="flex items-center gap-2">
          <span class="font-medium">#{{ selectedIncident.id }} {{ selectedIncident.host_name }}</span>
          <span>{{ selectedIncident.kind }} / {{ selectedIncident.severity }}</span>
          <button class="ml-auto underline" @click="selectedIncident = null">
            关闭
          </button>
        </div>
        <div>
          <div>开始：{{ formatTime(selectedIncident.started_at) }}</div>
          <div v-if="selectedIncident.ended_at">
            结束：{{ formatTime(selectedIncident.ended_at) }}（持续 {{ selectedIncident.ended_at - selectedIncident.started_at }}s）
          </div>
        </div>
        <div v-if="selectedIncident.rule_id">
          规则 ID：{{ selectedIncident.rule_id }}
        </div>
        <div v-if="selectedIncident.ai_summary">
          AI 摘要：{{ selectedIncident.ai_summary }}
        </div>
        <pre class="overflow-auto max-h-40 bg-white dark:bg-gray-900 p-1 rounded">{{ JSON.stringify(selectedIncident.detail_json, null, 2) }}</pre>
      </div>
      <div v-if="data && !data.incidents.length" class="text-sm text-gray-500">
        暂无事故
      </div>
    </div>

    <div>
      <h2 class="text-lg font-bold">
        外部探测
      </h2>
      <table v-if="data?.probes.length" class="w-full text-sm mt-2">
        <thead class="text-left text-gray-500">
          <tr><th>ID</th><th>类型</th><th>目标</th><th>状态</th><th>延迟</th><th>最近结果</th></tr>
        </thead>
        <tbody>
          <tr v-for="p in data.probes" :key="p.id" class="border-t border-gray-200 dark:border-gray-700">
            <td>{{ p.id }}</td>
            <td>{{ p.kind }}</td>
            <td class="text-xs">
              {{ p.target }}
            </td>
            <td>{{ p.ok === null || p.ok === undefined ? '—' : (p.ok ? 'OK' : 'FAIL') }}</td>
            <td>{{ p.latency_ms != null ? `${fmtNum(p.latency_ms, 0)}ms` : '—' }}</td>
            <td class="text-xs text-gray-500">
              {{ p.ts ? formatTime(p.ts) : '尚未执行' }}
            </td>
          </tr>
        </tbody>
      </table>
      <div v-else-if="data" class="text-sm text-gray-500">
        未配置探测
      </div>
    </div>
  </section>
</template>

<script setup lang="ts">
import { alertsApi } from '@/api/endpoints'
import type { Incident } from '@/api/types'
import { usePolling } from '@/composables/usePolling'
import { fmtNum, formatTime } from '@/utils'

const selectedIncident = ref<Incident | null>(null)
const { data, loading, error } = usePolling(
  async () => ({
    alerts: await alertsApi.list(),
    incidents: await alertsApi.incidents(undefined, 50),
    probes: await alertsApi.probes(),
  }),
  5000,
)
</script>
