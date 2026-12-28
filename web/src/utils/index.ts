// 视图工具：只依赖 API 类型（HostSnapshot 为单一事实源；移除旧 ServerData 适配层）。
import type { DiskSample, HostSnapshot } from '@/api/types'

export function formatBytes(bytes: number, decimals = 2) {
  if (!Number.isFinite(bytes) || bytes < 0)
    return '0 B'
  const k = 1024
  const dm = decimals < 0 ? 0 : decimals
  const sizes = ['B', 'KB', 'MB', 'GB', 'TB', 'PB', 'EB', 'ZB', 'YB']
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(k)), sizes.length - 1)
  return `${Number.parseFloat((bytes / k ** i).toFixed(dm))} ${sizes[i]}`
}

export function formatTime(seconds: number) {
  const date = new Date(seconds * 1000)
  const year = date.getFullYear()
  const month = (date.getMonth() + 1).toString().padStart(2, '0')
  const day = date.getDate().toString().padStart(2, '0')
  const hour = date.getHours().toString().padStart(2, '0')
  const minute = date.getMinutes().toString().padStart(2, '0')
  const second = date.getSeconds().toString().padStart(2, '0')
  return `${year}/${month}/${day} ${hour}:${minute}:${second}`
}

export function isOnline(server: HostSnapshot) {
  return server.online === true
}

export function isCountryFlagEmoji(text: string) {
  const regex = /[\uD800-\uDBFF][\uDC00-\uDFFF]/g
  return regex.test(text)
}

export function hasLoadData(server: HostSnapshot) {
  return server.load_1 === null
    && server.load_5 === null
    && server.load_15 === null
}

/** meta.labels → { k: v }（服务端 meta_json 新鲜度由注册/种子保证） */
export function labelsOf(server: HostSnapshot): Record<string, string> {
  const labels = (server.meta as Record<string, unknown>)?.labels ?? {}
  const out: Record<string, string> = {}
  for (const [k, v] of Object.entries(labels as Record<string, unknown>))
    out[k] = String(v)
  return out
}

export function locationOf(server: HostSnapshot): string {
  return String((server.meta as Record<string, unknown>)?.location ?? '')
}

/**
 * OS 图标名（对应 `web/public/image/os/<name>.svg`）：
 * 1. 主机标签 `labels.os` 优先（可写 archlinux/arch/pi/…）；
 * 2. 否则用采集器上报的 `sys_info.os_name`（linux/macos/freebsd/windows/android）。
 * 未知名称返回 ''（不渲染图标，避免 404）。
 */
export function osOf(server: HostSnapshot): string {
  const info = server.sys_info
  const candidates = [labelsOf(server).os, info?.os_distro, info?.os_name]
  for (const c of candidates) {
    const normalized = normalizeOs((c || '').toLowerCase().trim())
    if (normalized)
      return normalized
  }
  // 未知发行版（如 fedora/alpine/gentoo）回退通用 Linux 图标，而不是不显示
  const osName = (info?.os_name || '').toLowerCase()
  if (osName.includes('linux'))
    return 'linux'
  return ''
}

const OS_ALIASES: Record<string, string> = {
  darwin: 'macos',
  osx: 'macos',
  mac: 'macos',
  pi: 'raspberry',
  raspberrypi: 'raspberry',
  rhel: 'centos',
  redhat: 'centos',
  rocky: 'centos',
  alma: 'centos',
  almalinux: 'centos',
  window: 'windows',
  win: 'windows',
  raspbian: 'raspberry',
  manjaro: 'arch',
}

const OS_KNOWN = new Set([
  'linux', 'ubuntu', 'debian', 'centos', 'arch', 'archlinux',
  'freebsd', 'macos', 'windows', 'android', 'raspberry',
])

export function normalizeOs(name: string): string {
  if (!name)
    return ''
  const mapped = OS_ALIASES[name] ?? name
  return OS_KNOWN.has(mapped) ? mapped : ''
}

/** 运行时长（由 sys_info.boot_time 计算；无数据返回 '—'） */
export function uptimeOf(server: HostSnapshot): string {
  const boot = server.sys_info?.boot_time
  if (!boot)
    return '—'
  const secs = Math.max(Math.floor(Date.now() / 1000) - boot, 0)
  const d = Math.floor(secs / 86400)
  const h = Math.floor((secs % 86400) / 3600)
  const m = Math.floor((secs % 3600) / 60)
  if (d > 0)
    return `${d}d${h}h`
  if (h > 0)
    return `${h}h${m}m`
  return `${m}m`
}

export function diskUsagePercent(disk: DiskSample) {
  if (!disk.total)
    return 0
  return Math.round((disk.used / disk.total) * 100)
}

/** 内存/swap 单位：服务端 memory 与 swap 字段为 **KiB**（采集器 bytes/1024，各平台一致）；换算成字节仅供格式化。 */
export function kbToBytes(kb: number) {
  return kb * 1024
}

/** 数值显示格式化（f64 直出太丑）。 */
export function fmtNum(v: number | null | undefined, digits = 1): string {
  if (v === null || v === undefined || !Number.isFinite(v))
    return '0'
  return v.toFixed(digits)
}
