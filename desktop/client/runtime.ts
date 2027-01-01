import { useEffect, useRef, useState } from 'react'
import { invoke } from '@tauri-apps/api/core'
import { listen } from '@tauri-apps/api/event'

type Command = { action: 'connect' | 'refresh' } | { action: 'create' | 'switch'; name: string }
type Execution = { run_id: string; status: string; timeline_id: string }
type View = {
  pid: number
  sessions: string[]
  current: string
  history: { role: 'user' | 'assistant'; content: string }[]
  status: { online: boolean; subscriptions: number }
  snapshot: { session: string; cursor: number; foreground: Execution | null; pending_inputs: string[] }
}
type Connection = 'starting' | 'connected' | 'offline'

// Serialize selection and refresh. A reset rebinds the subscription, never the Python process.
export function useRuntime() {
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
      if (selecting) setBusy(true)
      if (command.action === 'connect') setConnection('starting')
      try {
        const next = await invoke<View>('session', command)
        if (lost.current === next.pid || next.snapshot.session !== next.current) throw Error()
        current.current = next
        setView(next)
        setConnection('connected')
        setError('')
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
        if (selecting) setBusy(false)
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
  return { view, connection, error, busy, request, clear: () => setError('') }
}
