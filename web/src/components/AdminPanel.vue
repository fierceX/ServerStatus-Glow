<template>
  <section class="space-y-4">
    <div v-if="!token" class="max-w-sm mx-auto rounded-xl bg-gray-100 dark:bg-gray-800 p-4 space-y-2">
      <h2 class="text-lg font-bold">
        管理员登录
      </h2>
      <input v-model="username" class="w-full rounded border px-2 py-1 dark:bg-gray-900" placeholder="用户名">
      <input v-model="password" type="password" class="w-full rounded border px-2 py-1 dark:bg-gray-900" placeholder="密码">
      <button class="rounded bg-black text-white px-3 py-1 dark:bg-white dark:text-black" @click="login">
        登录
      </button>
      <div v-if="message" class="text-sm text-red-500">
        {{ message }}
      </div>
    </div>

    <template v-else>
      <div class="flex items-center gap-2 flex-wrap">
        <button
          v-for="t in tabs" :key="t.id"
          class="rounded px-3 py-1 text-sm border"
          :class="tab === t.id ? 'bg-black text-white dark:bg-white dark:text-black' : 'hover:bg-gray-100 dark:hover:bg-gray-800'"
          @click="switchTab(t.id)"
        >
          {{ t.label }}
        </button>
        <button class="ml-auto rounded px-3 py-1 text-sm border" @click="logout">
          退出
        </button>
      </div>

      <div v-if="message" class="text-sm text-red-500">
        {{ message }}
      </div>

      <!-- 规则 -->
      <div v-if="tab === 'rules'" class="space-y-3">
        <div class="grid gap-2 sm:grid-cols-8 text-sm">
          <input v-model="ruleForm.name" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="name">
          <select v-model="ruleForm.metric" class="rounded border px-2 py-1 dark:bg-gray-900">
            <option v-for="m in metrics" :key="m" :value="m">
              {{ m }}
            </option>
          </select>
          <select v-model="ruleForm.op" class="rounded border px-2 py-1 dark:bg-gray-900">
            <option v-for="o in ops" :key="o" :value="o">
              {{ o }}
            </option>
          </select>
          <input v-model.number="ruleForm.threshold" type="number" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="threshold">
          <input v-model.number="ruleForm.duration_secs" type="number" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="duration(s)">
          <select v-model="ruleForm.severity" class="rounded border px-2 py-1 dark:bg-gray-900">
            <option value="warning">
              warning
            </option>
            <option value="critical">
              critical
            </option>
            <option value="info">
              info
            </option>
          </select>
          <input v-model="ruleForm.host_scope" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="scope (* / name:x / label:k=v / probe:p1)">
          <button class="rounded bg-black text-white px-3 py-1 dark:bg-white dark:text-black" @click="saveRule">
            {{ editingRuleId ? '保存修改' : '新建规则' }}
          </button>
        </div>
        <div class="flex flex-wrap gap-3 text-xs items-center">
          <span class="text-gray-500">通知渠道：</span>
          <label v-for="c in channels" :key="c.name" class="inline-flex items-center gap-1">
            <input v-model="ruleForm.channels" type="checkbox" :value="c.name">
            {{ c.name }} ({{ c.kind }})
          </label>
          <span v-if="!channels.length" class="text-gray-500">未配置渠道（config.toml [alerts.channels.*]）</span>
          <button v-if="editingRuleId" class="underline" @click="resetRuleForm">
            取消编辑
          </button>
        </div>
        <table class="w-full text-sm">
          <thead class="text-left text-gray-500">
            <tr><th>ID</th><th>名称</th><th>条件</th><th>级别</th><th>范围</th><th>渠道</th><th>启用</th><th /></tr>
          </thead>
          <tbody>
            <tr v-for="r in rules" :key="r.id" class="border-t border-gray-200 dark:border-gray-700">
              <td>{{ r.id }}</td>
              <td>{{ r.name }}</td>
              <td>{{ r.metric }} {{ r.op }} {{ r.threshold }} ({{ r.duration_secs }}s)</td>
              <td>{{ r.severity }}</td>
              <td class="text-xs">
                {{ r.host_scope }}
              </td>
              <td class="text-xs text-gray-500">
                {{ r.channels.join(', ') || '-' }}
              </td>
              <td>{{ r.enabled ? '是' : '否' }}</td>
              <td class="text-right space-x-2">
                <button class="text-xs underline" @click="toggleRule(r)">
                  {{ r.enabled ? '停用' : '启用' }}
                </button>
                <button class="text-xs underline" @click="editRule(r)">
                  编辑
                </button>
                <button class="text-xs underline" @click="dryRun(r.id)">
                  dry-run
                </button>
                <button class="text-xs text-red-500 underline" @click="removeRule(r.id)">
                  删除
                </button>
              </td>
            </tr>
          </tbody>
        </table>
        <pre v-if="dryResult" class="text-xs bg-gray-100 dark:bg-gray-800 p-2 rounded overflow-auto max-h-60">{{ dryResult }}</pre>
      </div>

      <!-- 主机 -->
      <div v-else-if="tab === 'hosts'" class="space-y-3">
        <div class="grid gap-2 sm:grid-cols-4 text-sm">
          <input v-model="hostForm.name" :disabled="editingHostId !== null" class="rounded border px-2 py-1 dark:bg-gray-900 disabled:opacity-50" placeholder="name（唯一）">
          <input v-model="hostForm.alias" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="alias">
          <input v-model="hostForm.group_id" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="group_id">
          <button class="rounded bg-black text-white px-3 py-1 dark:bg-white dark:text-black" @click="saveHost">
            {{ editingHostId ? '保存修改' : '新建主机' }}
          </button>
        </div>
        <button v-if="editingHostId" class="text-xs underline" @click="resetHostForm">
          取消编辑
        </button>
        <table class="w-full text-sm">
          <tbody>
            <tr v-for="h in hosts" :key="String(h.id)" class="border-t border-gray-200 dark:border-gray-700">
              <td>{{ h.id }}</td>
              <td>{{ h.name }}</td>
              <td>{{ h.alias }}</td>
              <td class="text-xs text-gray-500">
                {{ h.group_id }}
              </td>
              <td class="text-right space-x-2">
                <button class="text-xs underline" @click="editHost(h)">
                  编辑
                </button>
                <button class="text-xs text-red-500 underline" @click="removeHost(Number(h.id))">
                  删除
                </button>
              </td>
            </tr>
          </tbody>
        </table>
      </div>

      <!-- 用户 -->
      <div v-else-if="tab === 'users'" class="space-y-3">
        <div class="grid gap-2 sm:grid-cols-5 text-sm">
          <input v-model="userForm.username" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="username">
          <input v-model="userForm.password" type="password" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="密码(≥6)">
          <select v-model="userForm.role" class="rounded border px-2 py-1 dark:bg-gray-900">
            <option value="viewer">
              viewer
            </option>
            <option value="admin">
              admin
            </option>
          </select>
          <input v-model="userForm.group_scope" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="group_scope（viewer 可见分组，逗号分隔）">
          <button class="rounded bg-black text-white px-3 py-1 dark:bg-white dark:text-black" @click="createUser">
            新建用户
          </button>
        </div>
        <table class="w-full text-sm">
          <tbody>
            <tr v-for="u in users" :key="u.id" class="border-t border-gray-200 dark:border-gray-700">
              <td>{{ u.id }}</td>
              <td>{{ u.username }}</td>
              <td>{{ u.role }}</td>
              <td class="text-xs text-gray-500">
                {{ u.group_scope || '-' }}
              </td>
              <td class="text-right space-x-2">
                <button class="text-xs underline" @click="issueKey(u.id)">
                  API key
                </button>
                <button class="text-xs text-red-500 underline" @click="removeUser(u.id)">
                  删除
                </button>
              </td>
            </tr>
          </tbody>
        </table>
        <pre v-if="apiKey" class="text-xs bg-gray-100 dark:bg-gray-800 p-2 rounded">API key（仅显示一次）：{{ apiKey }}</pre>
      </div>

      <!-- 静默/维护 -->
      <div v-else-if="tab === 'silences' || tab === 'maintenance'" class="space-y-3">
        <div class="grid gap-2 sm:grid-cols-5 text-sm">
          <input v-model="windowForm.scope" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="scope（host:x / rule:1 / all）">
          <input v-model="windowForm.starts" type="datetime-local" class="rounded border px-2 py-1 dark:bg-gray-900">
          <input v-model="windowForm.ends" type="datetime-local" class="rounded border px-2 py-1 dark:bg-gray-900">
          <input v-model="windowForm.reason" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="reason">
          <button class="rounded bg-black text-white px-3 py-1 dark:bg-white dark:text-black" @click="createWindow">
            {{ tab === 'silences' ? '新建静默' : '新建维护' }}
          </button>
        </div>
        <table class="w-full text-sm">
          <tbody>
            <tr v-for="w in windows" :key="w.id" class="border-t border-gray-200 dark:border-gray-700">
              <td>{{ w.id }}</td>
              <td>{{ w.scope }}</td>
              <td class="text-xs">
                {{ new Date(w.starts_at * 1000).toLocaleString() }} → {{ new Date(w.ends_at * 1000).toLocaleString() }}
              </td>
              <td class="text-right">
                <button class="text-xs text-red-500 underline" @click="removeWindow(w.id)">
                  删除
                </button>
              </td>
            </tr>
          </tbody>
        </table>
      </div>

      <!-- 探测 -->
      <div v-else-if="tab === 'probes'" class="space-y-3">
        <div class="grid gap-2 sm:grid-cols-8 text-sm">
          <input v-model="probeForm.id" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="id">
          <select v-model="probeForm.kind" class="rounded border px-2 py-1 dark:bg-gray-900">
            <option v-for="k in probeKinds" :key="k" :value="k">
              {{ k }}
            </option>
          </select>
          <input v-model="probeForm.target" class="rounded border px-2 py-1 dark:bg-gray-900 sm:col-span-2" placeholder="target（host:port / URL / domain）">
          <input v-model.number="probeForm.interval_secs" type="number" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="interval(s)">
          <input v-model.number="probeForm.timeout_ms" type="number" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="timeout(ms)">
          <input v-model="probeForm.rule_binding" class="rounded border px-2 py-1 dark:bg-gray-900" placeholder="rule_binding（如 probe:p1）">
          <button class="rounded bg-black text-white px-3 py-1 dark:bg-white dark:text-black" @click="saveProbe">
            保存探测
          </button>
        </div>
        <div class="grid gap-2 sm:grid-cols-4 text-sm">
          <input v-model="probeForm.labels" class="rounded border px-2 py-1 dark:bg-gray-900 sm:col-span-2" placeholder="labels（JSON 或 k=v，可留空）">
          <label class="inline-flex items-center gap-1 text-sm">
            <input v-model="probeForm.enabled" type="checkbox"> 启用
          </label>
          <button v-if="editingProbe" class="text-xs underline text-left" @click="resetProbeForm">
            取消编辑
          </button>
        </div>
        <table class="w-full text-sm">
          <tbody>
            <tr v-for="p in probes" :key="String(p.id)" class="border-t border-gray-200 dark:border-gray-700">
              <td>{{ p.id }}</td>
              <td>{{ p.kind }}</td>
              <td class="text-xs">
                {{ p.target }}
              </td>
              <td class="text-xs text-gray-500">
                {{ p.interval_secs }}s / {{ p.timeout_ms }}ms {{ p.enabled ? '' : '(停用)' }}
              </td>
              <td class="text-right space-x-2">
                <button class="text-xs underline" @click="editProbe(p)">
                  编辑
                </button>
                <button class="text-xs text-red-500 underline" @click="removeProbe(String(p.id))">
                  删除
                </button>
              </td>
            </tr>
          </tbody>
        </table>
      </div>

      <!-- 审计 -->
      <div v-else-if="tab === 'audit'">
        <table class="w-full text-sm">
          <tbody>
            <tr v-for="a in audit" :key="a.id" class="border-t border-gray-200 dark:border-gray-700">
              <td class="text-xs text-gray-500">
                {{ new Date(a.ts * 1000).toLocaleString() }}
              </td>
              <td>{{ a.actor }}</td>
              <td>{{ a.action }}</td>
              <td class="text-xs">
                {{ a.target }}
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </template>
  </section>
</template>

<script setup lang="ts">
import { adminApi, authApi, getToken } from '@/api/endpoints'
import type { AuditEntry, ChannelInfo, ProbeDto, Rule, RuleReq, User } from '@/api/types'

const token = ref(getToken())
const tab = ref('rules')
const tabs = [
  { id: 'rules', label: '规则' },
  { id: 'hosts', label: '主机' },
  { id: 'users', label: '用户' },
  { id: 'silences', label: '静默' },
  { id: 'maintenance', label: '维护' },
  { id: 'probes', label: '探测' },
  { id: 'audit', label: '审计' },
]
const metrics = ['cpu', 'memory_usage', 'swap_usage', 'disk_usage', 'network_speed', 'ping_latency', 'ping_loss', 'online', 'probe_ok', 'probe_latency_ms', 'probe_cert_days']
const ops = ['>', '>=', '<', '<=', '==', '!=']
const probeKinds = ['tcp', 'http', 'https', 'dns', 'ssl']

const username = ref('admin')
const password = ref('')
const message = ref('')

const rules = ref<Rule[]>([])
const hosts = ref<Array<Record<string, unknown>>>([])
const users = ref<User[]>([])
const windows = ref<Array<{ id: number; scope: string; starts_at: number; ends_at: number }>>([])
const probes = ref<ProbeDto[]>([])
const channels = ref<ChannelInfo[]>([])
const audit = ref<AuditEntry[]>([])
const dryResult = ref('')
const apiKey = ref('')

const editingRuleId = ref<number | null>(null)
const editingHostId = ref<number | null>(null)
const editingProbe = ref(false)

function defaultRuleForm() {
  return {
    name: 'cpu-high',
    metric: 'cpu',
    op: '>=',
    threshold: 90,
    duration_secs: 300,
    severity: 'warning',
    host_scope: '*',
    channels: [] as string[],
    enabled: true,
  }
}
function defaultProbeForm() {
  return {
    id: '',
    kind: 'tcp',
    target: '127.0.0.1:80',
    interval_secs: 60,
    timeout_ms: 3000,
    enabled: true,
    labels: '',
    rule_binding: '',
  }
}

const ruleForm = reactive(defaultRuleForm())
const hostForm = reactive({ name: '', alias: '', group_id: '' })
const userForm = reactive({ username: '', password: '', role: 'viewer', group_scope: '' })
const windowForm = reactive({ scope: 'host:h1', starts: '', ends: '', reason: '' })
const probeForm = reactive(defaultProbeForm())

async function run<T>(fn: () => Promise<T>) {
  message.value = ''
  try {
    return await fn()
  }
  catch (e) {
    message.value = (e as Error).message
    return undefined
  }
}

async function loadChannels() {
  try {
    channels.value = await adminApi.channels.list()
  }
  catch {
    channels.value = []
  }
}

async function login() {
  const r = await run(() => authApi.login(username.value, password.value))
  if (r) {
    token.value = getToken()
    await loadChannels()
    await reload()
  }
}

function logout() {
  authApi.logout()
  token.value = ''
}

async function switchTab(id: string) {
  tab.value = id
  await reload()
}

async function reload() {
  if (tab.value === 'rules') {
    rules.value = (await run(() => adminApi.rules.list())) ?? []
    await loadChannels()
  }
  else if (tab.value === 'hosts') {
    hosts.value = (await run(() => adminApi.hosts.list())) ?? []
  }
  else if (tab.value === 'users') {
    users.value = (await run(() => adminApi.users.list())) ?? []
  }
  else if (tab.value === 'silences') {
    windows.value = (await run(() => adminApi.silences.list())) ?? []
  }
  else if (tab.value === 'maintenance') {
    windows.value = (await run(() => adminApi.maintenance.list())) ?? []
  }
  else if (tab.value === 'probes') {
    probes.value = (await run(() => adminApi.probes.list())) ?? []
  }
  else if (tab.value === 'audit') {
    audit.value = (await run(() => adminApi.audit.list())) ?? []
  }
}

function resetRuleForm() {
  editingRuleId.value = null
  Object.assign(ruleForm, defaultRuleForm())
}

function rulePayload(): RuleReq {
  return { ...ruleForm, channels: [...ruleForm.channels] }
}

function editRule(r: Rule) {
  editingRuleId.value = r.id
  Object.assign(ruleForm, {
    name: r.name,
    metric: r.metric,
    op: r.op,
    threshold: r.threshold,
    duration_secs: r.duration_secs,
    severity: r.severity,
    host_scope: r.host_scope,
    channels: [...r.channels],
    enabled: r.enabled,
  })
}

async function saveRule() {
  const id = editingRuleId.value
  const payload = rulePayload()
  const saved = id != null
    ? await run(() => adminApi.rules.update(id, payload))
    : await run(() => adminApi.rules.create(payload))
  if (!saved)
    return
  resetRuleForm()
  await reload()
}

async function toggleRule(r: Rule) {
  const payload: RuleReq = {
    name: r.name,
    metric: r.metric,
    op: r.op,
    threshold: r.threshold,
    duration_secs: r.duration_secs,
    severity: r.severity,
    host_scope: r.host_scope,
    channels: [...r.channels],
    enabled: !r.enabled,
  }
  await run(() => adminApi.rules.update(r.id, payload))
  await reload()
}

async function removeRule(id: number) {
  await run(() => adminApi.rules.remove(id))
  if (editingRuleId.value === id)
    resetRuleForm()
  await reload()
}

async function dryRun(id: number) {
  const r = await run(() => adminApi.rules.dryRun(id))
  dryResult.value = r ? JSON.stringify(r, null, 2) : ''
}

function resetHostForm() {
  editingHostId.value = null
  hostForm.name = ''
  hostForm.alias = ''
  hostForm.group_id = ''
}

function editHost(h: Record<string, unknown>) {
  editingHostId.value = Number(h.id)
  hostForm.name = String(h.name ?? '')
  hostForm.alias = String(h.alias ?? '')
  hostForm.group_id = String(h.group_id ?? '')
}

async function saveHost() {
  const id = editingHostId.value
  if (id != null)
    await run(() => adminApi.hosts.update(id, { alias: hostForm.alias, group_id: hostForm.group_id }))
  else
    await run(() => adminApi.hosts.create({ ...hostForm }))
  if (message.value)
    return
  resetHostForm()
  await reload()
}

async function removeHost(id: number) {
  await run(() => adminApi.hosts.remove(id))
  if (editingHostId.value === id)
    resetHostForm()
  await reload()
}

async function createUser() {
  await run(() => adminApi.users.create({ ...userForm }))
  await reload()
}

async function removeUser(id: number) {
  await run(() => adminApi.users.remove(id))
  await reload()
}

async function issueKey(id: number) {
  const r = await run(() => adminApi.users.apiKey(id))
  apiKey.value = r?.api_key ?? ''
}

async function createWindow() {
  const starts_at = Math.floor(new Date(windowForm.starts).getTime() / 1000)
  const ends_at = Math.floor(new Date(windowForm.ends).getTime() / 1000)
  const body = { scope: windowForm.scope, starts_at, ends_at, reason: windowForm.reason }
  await run(() => tab.value === 'silences' ? adminApi.silences.create(body) : adminApi.maintenance.create(body))
  await reload()
}

async function removeWindow(id: number) {
  await run(() => tab.value === 'silences' ? adminApi.silences.remove(id) : adminApi.maintenance.remove(id))
  await reload()
}

function resetProbeForm() {
  editingProbe.value = false
  Object.assign(probeForm, defaultProbeForm())
}

function editProbe(p: ProbeDto) {
  editingProbe.value = true
  Object.assign(probeForm, {
    id: p.id,
    kind: p.kind,
    target: p.target,
    interval_secs: p.interval_secs,
    timeout_ms: p.timeout_ms,
    enabled: p.enabled,
    labels: p.labels,
    rule_binding: p.rule_binding,
  })
}

async function saveProbe() {
  const saved = await run(() => adminApi.probes.upsert({ ...probeForm }))
  if (!saved)
    return
  resetProbeForm()
  await reload()
}

async function removeProbe(id: string) {
  await run(() => adminApi.probes.remove(id))
  if (editingProbe.value && probeForm.id === id)
    resetProbeForm()
  await reload()
}

onMounted(() => {
  if (token.value) {
    loadChannels()
    reload()
  }
})
</script>
