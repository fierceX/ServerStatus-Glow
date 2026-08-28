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
  updated: number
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
