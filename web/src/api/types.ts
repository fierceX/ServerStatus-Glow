// 类型与服务端 utoipa OpenAPI 手工同步（M2 阶段）；
// 完整生成：`pnpm gen:types`（openapi-typescript ← /openapi.json，M5 接入 CI diff 检查）。

export interface DiskSample {
  mount: string
  fs: string
  total: number
  used: number
  free: number
}

export interface NetQualitySample {
  carrier: string
  latency_ms?: number | null
  loss_rate?: number | null
}

export interface CustomSample {
  key: string
  value?: number | null
}

export interface SysInfoSample {
  host_name: string
  os_name: string
  /** 发行版 ID（debian/ubuntu/…；非 Linux 为 macos/freebsd/windows） */
  os_distro?: string | null
  os_arch: string
  os_release: string
  kernel_version: string
  cpu_num: number
  cpu_brand: string
  cpu_vendor_id: string
  boot_time: number
  client_version: string
}

/** GET /api/v1/status → servers[] */
export interface HostSnapshot {
  host_id: number
  name: string
  alias: string
  group_id: string
  meta: Record<string, unknown>
  online: boolean
  last_seen_ts?: number | null
  ts?: number | null
  cpu?: number | null
  load_1?: number | null
  load_5?: number | null
  load_15?: number | null
  memory_total?: number | null
  memory_used?: number | null
  swap_total?: number | null
  swap_used?: number | null
  network_in?: number | null
  network_out?: number | null
  network_rx?: number | null
  network_tx?: number | null
  online4?: boolean | null
  online6?: boolean | null
  tcp?: number | null
  udp?: number | null
  process?: number | null
  thread?: number | null
  disks: DiskSample[]
  net_quality: NetQualitySample[]
  custom: CustomSample[]
  sys_info?: SysInfoSample | null
  /** vnStat 月流量（启用且可用时存在；与 network_in/out 的自开机累计不同） */
  vnstat?: VnstatInfo | null
  updated: number
}

export interface VnstatInfo {
  /** "YYYY-MM" */
  month: string
  /** 当月累计下行字节（vnStat rx） */
  rx_bytes: number
  /** 当月累计上行字节（vnStat tx） */
  tx_bytes: number
  iface: string
  collected_at: number
}

export interface HistoryPoint {
  host: string
  ts: number
  cpu_avg?: number | null
  cpu_max?: number | null
  mem_avg?: number | null
  mem_max?: number | null
  net_in_delta?: number | null
  net_out_delta?: number | null
  net_rx_avg?: number | null
  net_tx_avg?: number | null
  online_ratio?: number | null
  disks: DiskSample[]
  net_quality: NetQualitySample[]
}

export interface HistoryWindow {
  host?: string | null
  granularity: number
  points: HistoryPoint[]
  next_cursor?: number | null
}

export interface StatusResponse {
  updated: number
  servers: HostSnapshot[]
}

// ---------- M3/M4：告警 / 事故 / 可用性 / 管理 ----------

export interface AlertState {
  rule_id: number
  rule_name: string
  host_id: number
  host_name: string
  phase: string
  condition_since?: number | null
  fired_at?: number | null
  last_transition_at?: number | null
  last_notified_at?: number | null
  cooldown_until?: number | null
  flapping_count: number
  last_value?: number | null
  last_eval_ts?: number | null
}

export interface Incident {
  id: number
  host_id?: number | null
  host_name: string
  host_meta_json: Record<string, unknown>
  kind: string
  severity: string
  started_at: number
  ended_at?: number | null
  rule_id?: number | null
  detail_json: Record<string, unknown>
  ai_summary?: string | null
}

export interface UptimeReport {
  host: string
  range: string
  granularity: number
  total_buckets: number
  up_buckets: number
  ratio: number
  mttr_secs?: number | null
  mtbf_secs?: number | null
  downtime_secs: number
  incident_count: number
}

export interface Rule {
  id: number
  name: string
  metric: string
  op: string
  threshold: number
  duration_secs: number
  severity: string
  enabled: boolean
  host_scope: string
  channels: string[]
  updated_at: number
}

export interface RuleReq {
  name: string
  metric: string
  op: string
  threshold: number
  duration_secs?: number
  severity?: string
  enabled?: boolean
  host_scope?: string
  channels?: string[]
}

export interface TimeWindow {
  id: number
  scope: string
  starts_at: number
  ends_at: number
  reason: string
  created_by: string
}

export interface TimeWindowReq {
  scope: string
  starts_at: number
  ends_at: number
  reason?: string
  created_by?: string
}

export interface ProbeLatest {
  id: string
  kind: string
  target: string
  enabled: boolean
  ts?: number | null
  ok?: boolean | null
  latency_ms?: number | null
  status_code?: number | null
  detail_json?: Record<string, unknown> | null
}

export interface User {
  id: number
  username: string
  role: string
  group_scope: string
  created_at: number
}

export interface AuditEntry {
  id: number
  actor: string
  action: string
  target: string
  ts: number
}
