// 类型化端点层（设计 §8.2）：所有请求集中在 api/，组件只做展示。
import { http, jsonInit } from './http'
import type {
  AlertState,
  AuditEntry,
  ChannelInfo,
  HistoryWindow,
  Incident,
  ProbeDto,
  ProbeLatest,
  Rule,
  RuleReq,
  StatusResponse,
  TimeWindow,
  TimeWindowReq,
  UptimeReport,
  User,
} from './types'

const TOKEN_KEY = 'glow-token'

export function getToken(): string {
  return localStorage.getItem(TOKEN_KEY) ?? ''
}

export function setToken(token: string) {
  if (token)
    localStorage.setItem(TOKEN_KEY, token)
  else
    localStorage.removeItem(TOKEN_KEY)
}

function authHeaders(): Record<string, string> {
  const t = getToken()
  return t ? { Authorization: `Bearer ${t}` } : {}
}

function authInit(body?: unknown, method = 'POST'): RequestInit {
  const init = body === undefined ? { method } : jsonInit(body, method)
  return { ...init, headers: { ...(init.headers as Record<string, string>), ...authHeaders() } }
}

export const statusApi = {
  snapshot(): Promise<StatusResponse> {
    return http<StatusResponse>('/api/v1/status')
  },
}

export const historyApi = {
  get(params: {
    host?: string
    start?: number
    end?: number
    granularity?: number
    disks?: boolean
    cursor?: number
    limit?: number
  }): Promise<HistoryWindow> {
    const q = new URLSearchParams()
    if (params.host)
      q.set('host', params.host)
    if (params.start !== undefined)
      q.set('start', String(params.start))
    if (params.end !== undefined)
      q.set('end', String(params.end))
    if (params.granularity !== undefined)
      q.set('granularity', String(params.granularity))
    if (params.disks)
      q.set('disks', 'true')
    if (params.cursor !== undefined)
      q.set('cursor', String(params.cursor))
    if (params.limit !== undefined)
      q.set('limit', String(params.limit))
    return http<HistoryWindow>(`/api/v1/history?${q.toString()}`)
  },
}

export const alertsApi = {
  list(host?: string): Promise<AlertState[]> {
    const q = host ? `?host=${encodeURIComponent(host)}` : ''
    return http<AlertState[]>(`/api/v1/alerts${q}`)
  },
  incidents(host?: string, limit = 100): Promise<Incident[]> {
    const q = new URLSearchParams({ limit: String(limit) })
    if (host)
      q.set('host', host)
    return http<Incident[]>(`/api/v1/incidents?${q.toString()}`)
  },
  uptime(host: string, range: 'day' | 'month' | 'year' = 'day'): Promise<UptimeReport> {
    return http<UptimeReport>(`/api/v1/uptime?host=${encodeURIComponent(host)}&range=${range}`)
  },
  maintenance(): Promise<TimeWindow[]> {
    return http<TimeWindow[]>('/api/v1/maintenance')
  },
  probes(): Promise<ProbeLatest[]> {
    return http<ProbeLatest[]>('/api/v1/probes')
  },
}

export const authApi = {
  async login(username: string, password: string): Promise<{ token: string; exp: number }> {
    const r = await http<{ token: string; exp: number }>('/api/v1/admin/auth', jsonInit({ username, password }))
    setToken(r.token)
    return r
  },
  logout() {
    setToken('')
  },
}

export const adminApi = {
  rules: {
    list: () => http<Rule[]>('/api/v1/admin/rules', { headers: authHeaders() }),
    create: (r: RuleReq) => http<Rule>('/api/v1/admin/rules', authInit(r)),
    update: (id: number, r: RuleReq) => http<Rule>(`/api/v1/admin/rules/${id}`, authInit(r, 'PATCH')),
    remove: (id: number) => http<void>(`/api/v1/admin/rules/${id}`, authInit(undefined, 'DELETE')),
    dryRun: (id: number) => http<{ rule_id: number; rule_name: string; hosts: Array<{ host: string; value?: number | null; satisfied?: boolean | null; phase: string }> }>(`/api/v1/admin/rules/${id}/dry-run`, authInit({})),
  },
  silences: {
    list: () => http<TimeWindow[]>('/api/v1/admin/silences', { headers: authHeaders() }),
    create: (w: TimeWindowReq) => http<TimeWindow>('/api/v1/admin/silences', authInit(w)),
    remove: (id: number) => http<void>(`/api/v1/admin/silences/${id}`, authInit(undefined, 'DELETE')),
  },
  maintenance: {
    list: () => http<TimeWindow[]>('/api/v1/admin/maintenance', { headers: authHeaders() }),
    create: (w: TimeWindowReq) => http<TimeWindow>('/api/v1/admin/maintenance', authInit(w)),
    remove: (id: number) => http<void>(`/api/v1/admin/maintenance/${id}`, authInit(undefined, 'DELETE')),
  },
  hosts: {
    list: () => http<Array<Record<string, unknown>>>('/api/v1/admin/hosts', { headers: authHeaders() }),
    create: (body: unknown) => http<unknown>('/api/v1/admin/hosts', authInit(body)),
    update: (id: number, body: unknown) => http<unknown>(`/api/v1/admin/hosts/${id}`, authInit(body, 'PATCH')),
    remove: (id: number) => http<void>(`/api/v1/admin/hosts/${id}`, authInit(undefined, 'DELETE')),
  },
  users: {
    list: () => http<User[]>('/api/v1/admin/users', { headers: authHeaders() }),
    create: (body: unknown) => http<User>('/api/v1/admin/users', authInit(body)),
    remove: (id: number) => http<void>(`/api/v1/admin/users/${id}`, authInit(undefined, 'DELETE')),
    apiKey: (id: number) => http<{ user_id: number; api_key: string }>(`/api/v1/admin/users/${id}/api-key`, authInit({})),
  },
  audit: {
    list: () => http<AuditEntry[]>('/api/v1/admin/audit', { headers: authHeaders() }),
  },
  channels: {
    list: () => http<ChannelInfo[]>('/api/v1/admin/channels', { headers: authHeaders() }),
  },
  probes: {
    list: () => http<ProbeDto[]>('/api/v1/admin/probes', { headers: authHeaders() }),
    upsert: (body: unknown) => http<unknown>('/api/v1/admin/probes', authInit(body)),
    remove: (id: string) => http<void>(`/api/v1/admin/probes/${id}`, authInit(undefined, 'DELETE')),
  },
}
