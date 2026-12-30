import mark from './icon.svg'
import { useEffect, useState, useRef } from 'react'
import { createRoot } from 'react-dom/client'
import { act, inspect, progress, offline, type View } from './bridge'
import './style.css'

const labels: Record<string, string> = {
  RUNNING: '执行中',
  PENDING: '已排队',
  COMPLETED: '已完成',
  PAUSED: '已暂停',
  PAUSING: '暂停中',
  INTERRUPTED: '已中断',
  CANCELLED: '已取消',
  CANCELLING: '取消中',
  FAILED: '失败',
}
function Probe() {
  const [view, setView] = useState<View>()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [live, setLive] = useState(false)
  const [tick, setTick] = useState(Date.now())
  const [deadline, setDeadline] = useState(0)
  const pid = useRef(0)
  const serial = useRef(0)
  const log = useRef<HTMLDivElement>(null)
  const task = view?.snapshot.tasks[0]
  const review = view?.snapshot.approval
  const suspended = task && ['PAUSED', 'INTERRUPTED'].includes(task.status)
  const active = task && ['RUNNING', 'PAUSING', 'CANCELLING', 'PENDING'].includes(task.status)

  async function refresh(connect = false) {
    const generation = ++serial.current
    try {
      const next = await inspect(connect)
      if (serial.current !== generation) return
      pid.current = next.pid
      setLive(true)
      setView(next)
      setDeadline(Date.now() + (next.snapshot.approval?.remaining_seconds ?? 0) * 1000)
      if (connect) setError('')
    } catch (e) {
      if (serial.current === generation) {
        setLive(false)
        setError(String(e))
      }
    }
  }
  useEffect(() => {
    let timer: number
    let restart: number
    const subscriptions = Promise.all([
      progress((id) => {
        if (id !== pid.current) return
        clearTimeout(timer)
        timer = window.setTimeout(() => void refresh(), 50)
      }),
      offline((id) => {
        if (id !== pid.current) return
        serial.current++
        clearTimeout(timer)
        setLive(false)
        restart = window.setTimeout(() => void refresh(true), 600)
      }),
    ])
    subscriptions.then(() => refresh(true)).catch((e) => setError(String(e)))
    return () => {
      clearTimeout(timer)
      clearTimeout(restart)
      void subscriptions.then((fns) => fns.forEach((f) => f()))
    }
  }, [])
  useEffect(() => {
    if (!review) return
    setTick(Date.now())
    const interval = setInterval(() => setTick(Date.now()), 500)
    return () => clearInterval(interval)
  }, [review])
  useEffect(() => {
    if (log.current) log.current.scrollTop = log.current.scrollHeight
    if (!view || !live || !view.messages.length || task?.status !== 'COMPLETED') return
    const id = task.run_id
    if (view.snapshot.pending_deliveries.includes(id)) {
      void act('ack', { delivery_id: id }).catch((e) => setError(String(e)))
    }
  }, [view, live])

  async function perform(fn: () => Promise<unknown>) {
    setBusy(true)
    setError('')
    try {
      await fn()
    } catch (e) {
      setError(String(e))
    } finally {
      setBusy(false)
      await refresh()
    }
  }
  function submit() {
    const request_id = localStorage.getItem('pending') || crypto.randomUUID()
    localStorage.setItem('pending', request_id)
    void perform(async () => {
      await act('submit', { request_id })
      localStorage.removeItem('pending')
    })
  }
  const disabled = busy || !live
  const decide = (allow: boolean) => {
    if (!review) return
    const { code, run_id, task_id } = review
    void perform(() => act('decide', { code, run_id, task_id, allow }))
  }
  return (
    <>
      <header>
        <img src={mark} alt="" />
        <b>Penguin</b>
        <span className="muted">桌面通信验证</span>
        <div className={live ? 'connected' : 'muted'}>
          {live ? '● 已连接' : '○ 连接中断'} · Python {view?.pid ?? '—'}
        </div>
        <button onClick={() => location.reload()}>刷新页面</button>
      </header>
      <main>
        <section>
          <small>本地测试 · 离线模型</small>
          <h1>读取样例文件</h1>
          <p>
            通过真实工具读取 <code>sample.md</code>，核对文件中的校验值。每次读取都需要你的批准。
          </p>
          <div className="actions">
            {!live ? (
              <button className="primary" onClick={() => refresh(true)}>
                重新连接
              </button>
            ) : !active && !suspended ? (
              <button className="primary" disabled={disabled} onClick={submit}>
                运行验证
              </button>
            ) : (
              task && (
                <>
                  {suspended ? (
                    <button
                      className="primary"
                      disabled={disabled}
                      onClick={() => perform(() => act('resume', { task_id: task.task_id }))}
                    >
                      继续任务
                    </button>
                  ) : (
                    <button
                      disabled={disabled || task.status !== 'RUNNING'}
                      onClick={() => perform(() => act('pause', { task_id: task.task_id }))}
                    >
                      暂停
                    </button>
                  )}
                  <button
                    disabled={disabled}
                    onClick={() => perform(() => act('cancel', { task_id: task.task_id }))}
                  >
                    取消任务
                  </button>
                </>
              )
            )}
          </div>
          {error && <p role="alert">{error}</p>}
          <article>
            <strong>
              {review ? '等待读取审批' : task ? (labels[task.status] ?? task.status) : '等待开始'}
            </strong>
            {task && (
              <div className="meta">
                任务 {task.task_id} · {task.reason || task.phase || task.status}
              </div>
            )}
            {review && (
              <>
                <pre>{review.preview}</pre>
                <div className="actions">
                  <button
                    className="primary"
                    disabled={disabled || deadline <= tick}
                    onClick={() => decide(true)}
                  >
                    允许本次
                  </button>
                  <button disabled={disabled} onClick={() => decide(false)}>
                    拒绝
                  </button>
                  <small>{Math.max(0, Math.ceil((deadline - tick) / 1000))} 秒</small>
                </div>
              </>
            )}
            {task?.status === 'COMPLETED' && <p>{view?.messages.at(-1)?.content}</p>}
            {task?.status === 'INTERRUPTED' && <p>任务已中断。确认后可从已保存的进度继续。</p>}
            {!task && <p>运行后可在审批期间刷新页面，或关闭窗口后从 Dock 重新打开。</p>}
          </article>
        </section>
        <aside>
          <h2>
            事件流 <span>游标 {view?.snapshot.cursor ?? 0}</span>
          </h2>
          <div ref={log} className="log">
            {!view?.events.length && <p>等待新的运行时事件</p>}
            {view?.events.map((e) => (
              <div key={e.seq} title={e.component ?? e.task_id}>
                <span>{e.seq}</span>
                <span>{e.kind}</span>
                <b>{e.state}</b>
              </div>
            ))}
          </div>
        </aside>
      </main>
      <footer>
        JSON-RPC v1　/　stdio　/　隔离工作区 <span>关闭窗口可保留任务　·　⌘ Q 退出</span>
      </footer>
    </>
  )
}
createRoot(document.getElementById('root')!).render(<Probe />)
