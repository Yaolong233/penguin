import { invoke } from '@tauri-apps/api/core'
import { listen } from '@tauri-apps/api/event'

export type Task = {
  task_id: string
  run_id: string
  status: string
  phase: string
  reason: string | null
}
type Review = {
  code: string
  task_id: string
  run_id: string
  preview: string
  remaining_seconds: number
}
export type Trace = {
  seq: number
  kind: string
  state: string
  component: string | null
  task_id: string
}
export type View = {
  pid: number
  snapshot: { tasks: Task[]; approval: Review | null; cursor: number; pending_deliveries: string[] }
  messages: { role: string; content: string }[]
  events: Trace[]
}
type Params = {
  submit: { request_id: string }
  pause: { task_id: string }
  cancel: { task_id: string }
  resume: { task_id: string }
  decide: Pick<Review, 'task_id' | 'run_id' | 'code'> & { allow: boolean }
  ack: { delivery_id: string }
}
export const inspect = (connect = false) =>
  invoke<View>('probe', { action: connect ? 'connect' : 'inspect', params: {} })
export const act = <K extends keyof Params>(action: K, params: Params[K]) =>
  invoke('probe', { action, params })
export const progress = (onEvent: (pid: number) => void) =>
  listen<{ pid: number; event: Trace }>('progress', ({ payload }) => onEvent(payload.pid))
export const offline = (onClose: (pid: number) => void) =>
  listen<number>('offline', ({ payload }) => onClose(payload))
