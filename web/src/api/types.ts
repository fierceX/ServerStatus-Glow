// 前端类型唯一来源：OpenAPI 生成文件（openapi-typescript）。
// 契约链路：crates/server/src/dto.rs（utoipa）→ openapi.json → generated.d.ts。
// 禁止在本文件手写字段；需要新字段时改 Rust DTO 后执行 `make openapi`。
import type { components } from './generated'

type Schemas = components['schemas']

export type DiskSample = Schemas['DiskDto']
export type NetQualitySample = Schemas['NetQualityDto']
export type CustomSample = Schemas['CustomMetricDto']
export type SysInfoSample = Schemas['SysInfoDto']
export type VnstatInfo = Schemas['VnstatDto']
export type HostSnapshot = Schemas['HostSnapshotDto']
export type HistoryPoint = Schemas['HistoryPointDto']
export type HistoryWindow = Schemas['HistoryWindowDto']
export type StatusResponse = Schemas['StatusResponse']
export type AlertState = Schemas['AlertStateDto']
export type Incident = Schemas['IncidentDto']
export type UptimeReport = Schemas['UptimeReportDto']
export type Rule = Schemas['RuleDto']
export type RuleReq = Schemas['RuleReq']
export type TimeWindow = Schemas['WindowDto']
export type TimeWindowReq = Schemas['WindowReq']
export type ProbeLatest = Schemas['ProbeLatestDto']
export type ProbeDto = Schemas['ProbeDto']
export type ChannelInfo = Schemas['ChannelInfoDto']
export type User = Schemas['UserDto']
export type AuditEntry = Schemas['AuditDto']
