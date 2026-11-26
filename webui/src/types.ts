export type Phase =
  | 'staged'
  | 'creating'
  | 'serving'
  | 'stopping'
  | 'destroying'
  | 'releasing'
  | 'failed'
export type StopMode = 'drain' | 'at_yield' | 'force'
export interface PackageMetadata {
  authors?: string[]
  repository?: string | null
  license?: string | null
  readme?: string | null
  homepage?: string | null
  documentation?: string | null
  keywords?: string[]
}
export interface Release extends PackageMetadata {
  version: string
  name: string | null
  description: string | null
}
export interface Instance {
  id: string
  release: Release
  sha256: string
}
export type InstanceFailure =
  | { kind: 'dispatch'; error: unknown }
  | { kind: 'lifecycle'; phase: 'create' | 'destroy'; schema: unknown; error: unknown }
export type Lifecycle =
  | { phase: 'staged'; replacement: Release | null }
  | { phase: 'creating' | 'serving'; instance: Instance }
  | {
      phase: 'stopping'
      instance: Instance
      mode: StopMode
      replacement: Release | null
    }
  | { phase: 'destroying' | 'releasing'; instance: Instance; replacement: Release | null }
  | { phase: 'failed'; reason: string; failure: InstanceFailure }
export interface Interface {
  path: string
  queued: number
}
export interface Module {
  object: string
  published: Release
  lifecycle: Lifecycle
  interfaces: Interface[]
  uses: { object: string; interface: string }[]
  subscriptions: { source: string; event: string; interface: string }[]
  events: string[]
  activated: string | null
  budget: {
    control_tasks_used: number
    notifications_used: number
    notification_bytes_used: number
    requests_used: number
    requests_max: number
    input_bytes_used: number
    input_bytes_max: number
  }
  queued_next: number
}
export interface Host {
  object: string
  interfaces: Interface[]
  events: string[]
}
export interface Snapshot {
  sampled_at_ms: number
  parallelism: number
  memory_limit_bytes: number
  modules: Module[]
  hosts: Host[]
  requests: ManagementRequest[]
}
export type TaskPhase = 'queued' | 'deferred' | 'advancing' | 'waiting'
export interface TaskSummary {
  id: string
  object: string
  interface: string
  context: {
    caller: string
    origin: { Principal: string } | { External: { issuer: string; subject: string } }
  }
  kind: 'call' | 'send'
  phase: TaskPhase
  reply_to: string | null
  admitted_at_ms: number
  input_bytes: number
}
export interface TaskPage {
  total: number
  offset: number
  limit: number
  tasks: TaskSummary[]
}
export interface ManagementRequest {
  id: number
  kind: 'load' | 'reload' | 'unload'
  objects: string[]
  mode: StopMode
  phase: 'preparing' | 'waiting' | 'committed'
}
export interface Manifest {
  package: PackageMetadata & {
    id: string
    version: string
    name?: string
    description?: string
    'license-file'?: string
  }
  module: string
  lifecycle_error: unknown
  activated: string | null
  events: { path: string; input: unknown; access: unknown }[]
  configs: { key: string; schema: unknown; default: unknown; access: unknown }[]
  provides: { path: string; input: unknown; output: unknown; access: unknown }[]
  uses: { object: string; interface: string; input: unknown; output: unknown }[]
  subscriptions: { source: string; event: string; interface: string }[]
}
export type LocalPackage =
  | { status: 'ready'; directory: string; manifest: Manifest; source: string }
  | { status: 'invalid'; directory: string; message: string }
export interface LoadPlan {
  object: string
  order: { directory: string; manifest: Manifest }[]
}
export interface Timed<T> {
  read_at_ms: number
  data: T
}
export interface ConfigKey {
  key: string
  schema: string
}
export type ValueTree =
  | { kind: 'scalar'; type_name: string; text: string }
  | { kind: 'bytes'; length: number; preview_hex: string }
  | { kind: 'sequence'; type_name: string; length: number; items: ValueTree[]; truncated: boolean }
  | { kind: 'record'; fields: { name: string; value: ValueTree }[]; truncated: boolean }
  | {
      kind: 'map'
      length: number
      entries: { key: ValueTree; value: ValueTree }[]
      truncated: boolean
    }
  | { kind: 'variant'; tag: string; body: ValueTree }
  | { kind: 'omitted' }
export interface ConfigEntry {
  schema: string
  current: ValueTree
  default: ValueTree
  is_default: boolean
  writable: boolean
}
export type Loadable<T> =
  | { status: 'idle' }
  | { status: 'loading' }
  | { status: 'ready'; value: T }
  | { status: 'error'; message: string; httpStatus?: number }
export const phaseLabel: Record<Phase, string> = {
  staged: '等待创建',
  creating: '初始化',
  serving: '可接纳',
  stopping: '停止中',
  destroying: '清理中',
  releasing: '释放资源',
  failed: '失败',
}
export function bytes(value: number): string {
  if (value < 1024) return `${value} B`
  if (value < 1024 ** 2) return `${(value / 1024).toFixed(1)} KiB`
  return `${(value / 1024 ** 2).toFixed(1)} MiB`
}
export function time(value: number): string {
  return new Date(value).toLocaleTimeString('zh-CN', { hour12: false })
}
