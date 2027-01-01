import { useEffect, useRef, useState, type ReactNode } from 'react'
import { createRoot } from 'react-dom/client'
import { Activity, BookOpen, Check, ChevronDown, Compass, Copy, FileText, FolderOpen,
  HardDrive, ListChecks, Monitor, Moon, PanelLeft, RefreshCw, Search, Settings2,
  SquarePen, Sun, Trash2, X } from 'lucide-react'
import { useRuntime } from './runtime'
import logo from './penguin.svg'
import './theme.css'

const themes = [['light', '浅色', Sun], ['dark', '深色', Moon], ['system', '跟随系统', Monitor]] as const
const prompts = [
  [FileText, '整理文件', '帮我整理这些文件，按主题分类，先给出整理方案。'],
  [Compass, '规划旅行', '帮我规划一次去【目的地】的旅行，出发时间是【日期】，预算为【金额】。'],
  [BookOpen, '研究问题', '我想了解这个问题，请列出关键观点、依据和需要进一步核实的地方。'],
  [ListChecks, '安排日程', '帮我安排今天的日程，按优先级整理以下事项。'],
] as const
type Panel = 'create' | 'search' | 'settings' | 'runtime' | 'folder' | null
const label = (name: string) => name === 'main' ? '默认对话' : name
const draftKey = (name: string) => 'penguin.draft.' + name

function Dialog({ title, close, children }: { title: string; close: () => void; children: ReactNode }) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    ref.current?.showModal()
    ref.current?.querySelector('input')?.focus()
  }, [])
  return <dialog ref={ref} aria-label={title} onCancel={close}
    onClick={(event) => { if (event.target === ref.current) close() }}>
    <section>
      <header><h2>{title}</h2><button aria-label="关闭" onClick={close}><X /></button></header>
      {children}
    </section>
  </dialog>
}

function App() {
  const { view, busy, connection, request, error, clear } = useRuntime()
  const [collapsed, collapse] = useState(false)
  const [theme, setTheme] = useState(localStorage.getItem('appearance') || 'light')
  const [panel, setPanel] = useState<Panel>(null)
  const [query, setQuery] = useState('')
  const [drafts, setDrafts] = useState<Record<string, string>>({})
  const [notice, setNotice] = useState('')
  const editor = useRef<HTMLTextAreaElement>(null)
  const name = view?.current ?? 'main'
  const key = draftKey(name)
  const text = drafts[key] ?? sessionStorage.getItem(key) ?? ''
  const live = connection === 'connected'
  const status = live ? '本地服务已连接' : connection === 'starting' ? '正在连接…' : '本地服务已断开'
  const sessions = view?.sessions ?? []
  const duplicate = sessions.some(n => n === query.trim() || label(n) === query.trim())
  const filtered = sessions.filter(n => label(n).toLowerCase().includes(query.trim().toLowerCase()))

  function open(next: Panel) {
    clear()
    setQuery('')
    setPanel(next)
  }
  function edit(value: string) {
    setDrafts(old => ({ ...old, [key]: value }))
    if (value) sessionStorage.setItem(key, value)
    else sessionStorage.removeItem(key)
    setNotice('')
  }
  async function select(action: 'create' | 'switch', value: string) {
    if (busy || !live) return
    if (await request({ action, name: value })) {
      setPanel(null)
      setNotice('')
      requestAnimationFrame(() => editor.current?.focus())
    }
  }
  useEffect(() => {
    document.documentElement.dataset.theme = theme
    localStorage.setItem('appearance', theme)
  }, [theme])
  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if (panel || !live || busy || !(event.metaKey || event.ctrlKey)) return
      const mode = event.key === 'n' ? 'create' : event.key === 'k' ? 'search' : event.key === ',' ? 'settings' : null
      if (mode) { event.preventDefault(); open(mode) }
    }
    window.addEventListener('keydown', shortcut)
    return () => window.removeEventListener('keydown', shortcut)
  }, [panel, live, busy])

  const toggle = <button aria-label="切换侧边栏" title="切换侧边栏" onClick={() => collapse(!collapsed)}><PanelLeft /></button>
  const runtime = <button className="connection" onClick={() => open('runtime')}><i className={connection}/>{status}</button>
  return <div className={collapsed ? 'layout compact' : 'layout'}>
    {!collapsed && <aside>
      <header data-tauri-drag-region>{toggle}</header>
      <button disabled={!live || busy} onClick={() => open('create')}><SquarePen />新对话<kbd>⌘ N</kbd></button>
      <button disabled={!live || busy} onClick={() => open('search')}><Search />搜索对话<kbd>⌘ K</kbd></button>
      <button onClick={() => open('runtime')}><Activity />运行状态</button>
      <h3>我的对话</h3>
      <nav>{[...sessions].reverse().map(n =>
        <button key={n} aria-current={n === name} disabled={!live || busy} onClick={() => select('switch', n)}>
          <span>{label(n)}</span>{sessionStorage.getItem(draftKey(n)) && <small>草稿</small>}
        </button>)}</nav>
      <button className="brand" aria-label="外观设置" onClick={() => open('settings')}><img src={logo}/>Penguin<Settings2 /></button>
    </aside>}
    <main>
      <header data-tauri-drag-region>{collapsed && toggle}<b>{view ? label(name) : 'Penguin'}</b>{runtime}
        {collapsed && <button aria-label="外观设置" onClick={() => open('settings')}><Settings2 /></button>}
      </header>
      {(!live || error) && !panel && <div className="banner" role="status">{error || status}
        {connection === 'offline' && <button onClick={() => request({action:'connect'})}><RefreshCw />重新连接</button>}
      </div>}
      <article className={view?.history.length ? 'thread' : 'home'}>
        {view?.history.length ? <div className="messages">{view.history.map((m,i) =>
          <p key={i} className={m.role}>{m.content}</p>)}</div> :
          <div className="hero"><img src={logo} alt="Penguin"/><h1>今天想一起做点什么？</h1></div>}
        <section className="composer">
          <textarea ref={editor} aria-label="对话草稿" disabled={!view || busy} value={text}
            placeholder="先记下想法，或从下方选择一个开始…" onChange={e => edit(e.target.value)} />
          <footer>
            <button onClick={() => open('folder')}><FolderOpen />工作目录<ChevronDown size={13}/></button>
            <span>{notice || '本地草稿'}</span>
            {text && <button title="清空草稿" aria-label="清空草稿" onClick={() => edit('')}><Trash2 /></button>}
            <button className="copy" title="复制草稿" aria-label="复制草稿" disabled={!text}
              onClick={async () => {
                try { await navigator.clipboard.writeText(text); setNotice('已复制') }
                catch { editor.current?.select(); setNotice('按 ⌘ C 复制') }
              }}><Copy /></button>
          </footer>
        </section>
        <div className="hint"><HardDrive />草稿仅在本窗口保留，尚未连接模型</div>
        {!text && <div className="prompts">{prompts.map(([Icon, title, template]) =>
          <button key={title} disabled={!view || busy} onClick={() => { edit(template); editor.current?.focus() }}><Icon />{title}</button>)}</div>}
      </article>
    </main>
    {panel && <Dialog title={{create:'新对话',search:'搜索对话',settings:'外观',runtime:'运行状态',folder:'工作目录'}[panel]} close={() => open(null)}>
      {(panel === 'search' || panel === 'create') && <form onSubmit={event => {
        event.preventDefault()
        if (panel === 'create' && query.trim() && !duplicate) void select('create', query.trim())
        if (panel === 'search' && filtered.length) void select('switch', filtered[0])
      }}>
        <input aria-label="对话名称" placeholder={panel === 'create' ? '为对话取个名字' : '输入对话名称'} maxLength={80}
          value={query} onChange={e => { clear(); setQuery(e.target.value) }}/>
        {panel === 'create' && duplicate && <p role="alert">已有同名对话，请换一个名称。</p>}
        {panel === 'create' ? <footer><button className="primary" disabled={!live || busy || duplicate || !query.trim()}>创建对话</button></footer> :
          <nav>{filtered.map(n => <button key={n} type="button" onClick={() => select('switch', n)}><span>{label(n)}</span>{n===name && <Check/>}</button>)}
          {!filtered.length && <p>没有匹配的对话</p>}</nav>}
      </form>}
      {panel === 'settings' && <div className="themes">{themes.map(([id, title, Icon]) =>
        <button key={id} aria-pressed={id === theme} onClick={() => setTheme(id)}><Icon/>{title}{id === theme && <Check/>}</button>)}</div>}
      {panel === 'runtime' && <>
        <p>{status} · {live ? 'App Server v2' : '等待重新同步'}</p>
        {live && view && <dl><dt>模型</dt><dd>{view.status.online ? '在线' : '未连接'}</dd>
          <dt>本地对话</dt><dd>{sessions.length}</dd><dt>事件订阅</dt><dd>{view.status.subscriptions}</dd>
          <dt>当前对话排队输入</dt><dd>{view.snapshot.pending_inputs.length}</dd>
          <dt>最近前台执行</dt><dd>{view.snapshot.foreground?.status ?? '暂无'}</dd></dl>}
        <footer><button onClick={() => request({action:'connect'})} disabled={connection==='starting'}><RefreshCw />{live ? '重新同步' : '重新连接'}</button>
          <button onClick={() => location.reload()}>重新载入窗口</button></footer>
      </>}
      {panel === 'folder' && <><p>桌面版使用独立的本机目录。切换对话不会改变文件访问范围。</p>
        <code>~/Library/Application Support/local.penguin.desktop/Workspace</code>
        <p>当前仅管理本地对话和草稿，未启用文件工具。</p></>}
      {error && <p role="alert">{error}</p>}
    </Dialog>}
  </div>
}

createRoot(document.getElementById('root')!).render(<App/>)
