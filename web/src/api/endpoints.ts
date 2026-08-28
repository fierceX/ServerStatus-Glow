// 类型化端点层（设计 §8.2）。类型与 /openapi.json 手工同步（存在 src/api/types.ts）。
import { http } from './http'
import type { HistoryWindow, StatusResponse } from './types'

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
