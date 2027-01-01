import { useEffect, useRef, useState } from 'react'
import type { Entry } from './Feed'
import type { Review, Question, Activity } from './Activity'
import { invoke } from '@tauri-apps/api/core'
import { listen } from '@tauri-apps/api/event'

type Operation = { action: 'chat'; method: string; params: Record<string, unknown> }
  | { action: 'configure'; url: string; model: string; key: string; workspace:boolean; saved?:string }
type Command = Operation | { action: 'connect' | 'refresh' } | { action: 'create' | 'switch'; name: string }
type Execution = { run_id: string; status: string; timeline_id: string; tokens: number; reason: string | null }
type View = {
  feed:{items:Entry[]; truncated:boolean}
  pid: number
  sessions: string[]
  current: string
  model: string | null
  workspace: boolean
  activity: Activity | null
  question: Question | null
  history: {
    turns: { id: number; question: string; answer: string; run_id: string | null }[]
    preview: { text: string; run_id: string } | null
    prompt: string | null
  }
  controls: { actions: string[]; blocked_reason:string|null }
  queue: { items: { input_id: string; preview: string; withdrawal: string | null }[]; resumable_batch_id: string | null }
  status: { online: boolean; subscriptions: number }
  snapshot: { approval:Review|null; session: string; cursor: number; foreground: Execution | null; pending_inputs: string[]; pending_deliveries: string[] }
}
type Connection = 'starting' | 'connected' | 'offline'

// Serialize selection and refresh. A reset rebinds the subscription, never the Python process.
export function useRuntime(inFeed:boolean) {
  const [view, setView] = useState<View>()
  const [connection, setConnection] = useState<Connection>('starting')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const current = useRef<View | undefined>(undefined)
  const serial = useRef(Promise.resolve())
  const lost = useRef(0)

  function request(command: Command) {
    const task = serial.current.then(async () => {
      const selecting = command.action === 'switch' || command.action === 'create'
      const mutation = command.action === 'configure' || command.action === 'chat'
      const block = selecting || (mutation && !(command.action === 'chat' && command.method === 'delivery.ack'))
      if (block) setBusy(true)
      if (command.action === 'connect') setConnection('starting')
      try {
        if (mutation) {
          try {
            if (command.action === 'configure') {
              await invoke('configure', {url:command.url, model:command.model, key:command.key, workspace:command.workspace,saved:command.saved??null})
            } else {
              await invoke('chat', {action:command.method, params:command.params})
            }
          } catch (e) {
            if (command.action === 'configure' && lost.current === current.current?.pid) setConnection('offline')
            setError(command.action === 'configure' ? String(e) :
              command.method==='run.decide' || command.method==='question.answer'
                ? '请求可能已过期或处理，请核对最新状态。' : '操作未确认，请先核对对话与队列，再重试。')
            if (command.action==='chat' && command.method!=='delivery.ack') void request({action:'refresh'})
            return false
          }
        }
        const next = await invoke<View>('session', mutation ?
          {action: command.action === 'configure' ? 'connect' : 'refresh'} : command)
        if (lost.current === next.pid || next.snapshot.session !== next.current) throw Error()
        current.current = next
        setView(next)
        setConnection('connected')
        if (command.action !== 'refresh') setError('')
        return true
      } catch (failure) {
        if (selecting && String(failure).includes('-32005')) {
          setError(command.action === 'create' ? '名称已使用或无效，请换一个名称。' : '无法切换，请刷新会话列表。')
        } else {
          setConnection('offline')
          setError('本地服务连接中断。重新连接后会核对会话，草稿仍然保留。')
        }
        return false
      } finally {
        if (block) setBusy(false)
      }
    })
    serial.current = task.then(() => {})
    return task
  }

  useEffect(() => {
    let timer = 0
    let disposed = false
    const bindings = [
      listen<number>('offline', ({ payload }) => {
        lost.current = payload
        if (payload !== current.current?.pid) return
        setConnection('offline')
        setError('本地服务已断开，草稿仍然保留。')
      }),
      listen<number>('resync', ({ payload }) => {
        if (payload === current.current?.pid) void request({ action: 'connect' })
      }),
      listen<{ pid: number }>('progress', ({ payload }) => {
        if (payload.pid !== current.current?.pid || timer) return
        timer = window.setTimeout(() => {
          timer = 0
          void request({ action: 'refresh' })
        }, 120)
      }),
    ]
    Promise.all(bindings).then(() => {
      if (!disposed) void request({ action: 'connect' })
    }).catch(() => {
      setError('无法监听本地服务，请重新载入窗口。')
      setConnection('offline')
    })
    return () => {
      disposed = true
      clearTimeout(timer)
      bindings.forEach((binding) => void binding.then((unbind) => unbind(), () => {}))
    }
  }, [])
  useEffect(() => {
    if (!view || connection !== 'connected') return
    const {foreground, pending_deliveries} = view.snapshot
    // Acknowledge only committed turns mounted in this session.
    const delivery = !inFeed && pending_deliveries.find(id => view.history.turns.some(t => t.run_id === id))
    if (delivery) {
      void request({action:'chat', method:'delivery.ack', params:{session:view.current, delivery_id:delivery}})
    } else if (inFeed || (view.feed.items.some(item=>item.session!==view.current && ['RUNNING','PAUSING','CANCELLING'].includes(item.status)) && foreground?.status!=='RUNNING')) {
      const timer=window.setTimeout(()=>void request({action:'refresh'}),1600)
      return ()=>clearTimeout(timer)
    } else if (view.question) {
      const until = Math.max(500,view.question.expires*1000-Date.now()+100)
      const timer = window.setTimeout(()=>void request({action:'refresh'}),until)
      return ()=>clearTimeout(timer)
    } else if (foreground && ['RUNNING','PAUSING','CANCELLING'].includes(foreground.status)) {
      const timer = window.setTimeout(() => void request({action:'refresh'}), view.snapshot.approval ? 900 : 200)
      return () => clearTimeout(timer)
    }
  }, [view, connection, inFeed])
  return { view, connection, error, busy, request, clear: () => setError('') }
}
