import { useEffect, useRef, useState, type ReactNode } from 'react'
import { createRoot } from 'react-dom/client'
import { ArrowUp, Plus, FolderPlus, Folder, ChevronLeft, ChevronRight, PanelRight, Ellipsis, ShieldCheck, Boxes, Pause, Square, Activity, BookOpen, Check, ChevronDown, Compass, Copy, FileText, FolderOpen,
  HardDrive, ListChecks, Monitor, Moon, PanelLeft, RefreshCw, Search, Settings2,
  SquarePen, Sun, Trash2, X } from 'lucide-react'
import { useRuntime } from './runtime'
import { invoke } from '@tauri-apps/api/core'
import { Approval, Clarify } from './Activity'
import { Models } from './Models'
import { Feed, category, label } from './Feed'
import { Thread } from './Chat'
import logo from './penguin.svg'
import './theme.css'

const themes = [['light', '浅色', Sun], ['dark', '深色', Moon], ['system', '跟随系统', Monitor]] as const
const prompts = [
  [FileText, '整理文件', '帮我整理这些文件，按主题分类，先给出整理方案。'],
  [Compass, '规划旅行', '帮我规划一次去【目的地】的旅行，出发时间是【日期】，预算为【金额】。'],
  [BookOpen, '研究问题', '我想了解这个问题，请列出关键观点、依据和需要进一步核实的地方。'],
  [ListChecks, '安排日程', '帮我安排今天的日程，按优先级整理以下事项。'],
] as const
type Panel = 'group' | 'move' | 'tools' | 'withdraw' | 'model' | 'create' | 'search' | 'settings' | 'runtime' | 'folder' | null
type Group={name:string;members:string[]}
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
  const [inFeed,showFeed]=useState(false)
  const [inspector,inspect]=useState(false)
  const [groups,setGroups]=useState<Group[]>(()=>JSON.parse(localStorage.getItem('penguin.groups')||'[]'))
  const [target,setTarget]=useState('')
  const [back,setBack]=useState<string[]>([])
  const [forward,setForward]=useState<string[]>([])
  const [mode,setMode]=useState('queue')
  const { view, busy, connection, request, error, clear } = useRuntime(inFeed)
  const [collapsed, collapse] = useState(false)
  const [theme, setTheme] = useState(localStorage.getItem('appearance') || 'light')
  const [withdrawId, setWithdrawId] = useState('')
  const [panel, setPanel] = useState<Panel>(null)
  const [query, setQuery] = useState('')
  const [drafts, setDrafts] = useState<Record<string, string>>({})
  const [notice, setNotice] = useState('')
  const editor = useRef<HTMLTextAreaElement>(null)
  const name = view?.current ?? 'main'
  const key = draftKey(name)
  const idKey = 'penguin.request.' + name
  const text = drafts[key] ?? sessionStorage.getItem(key) ?? ''
  const live = connection === 'connected'
  const status = live ? '本地服务已连接' : connection === 'starting' ? '正在连接…' : '本地服务已断开'
  const sessions = view?.sessions ?? []
  const duplicate = sessions.some(n => n === query.trim() || label(n) === query.trim())
  const filtered = sessions.filter(n => label(n).toLowerCase().includes(query.trim().toLowerCase()))

  const run = view?.snapshot.foreground
  const thread = !!(view?.history.turns.length || run)
  const review = view?.snapshot.approval
  const question = view?.question
  const actions = view?.controls.actions ?? []
  const disabled = !live || busy
  const feed=view?.feed.items??[]
  const need=feed.filter(item=>category(item)===1).length
  const group=groups.find(g=>g.members.includes(name))?.name
  const arriving=!!actions.includes('steer')
  const route=inFeed?'':name
  const sendMode=review?'steer':arriving?mode:'queue'
  useEffect(()=>setMode('queue'),[name,run?.run_id])
  function saveGroups(next:Group[]){
    localStorage.setItem('penguin.groups',JSON.stringify(next))
    setGroups(next)
  }
  function move(session:string,to:string){
    saveGroups(groups.map(g=>({...g,members:g.name===to?[...g.members.filter(n=>n!==session),session]:g.members.filter(n=>n!==session)})))
  }
  function remember(){
    setBack(old=>[...old.slice(-39),route]);setForward([])
  }
  async function navigate(dest:string,direction=0){
    if(disabled || route===dest)return
    if(dest && dest!==name && !await request({action:'switch',name:dest}))return
    if(direction<0){setBack(back.slice(0,-1));setForward([...forward,route])}
    else if(direction>0){setForward(forward.slice(0,-1));setBack([...back,route])}
    else remember()
    showFeed(!dest);setNotice('');open(null)
  }
  function sessionRow(n:string){
    const item=feed.find(e=>e.session===n)
    const marker=item?category(item):0
    return <button key={n} aria-current={!inFeed && n===name && (thread || name!=='main')} disabled={disabled} onClick={()=>navigate(n)}>
      <span>{label(n)}</span>{sessionStorage.getItem(draftKey(n)) && <small>草稿</small>}
      {marker>0 && marker<4 && <i className={'mark g'+marker} title={['','需要处理','进行中','已暂停'][marker]}/>}
    </button>
  }
  const pending = useRef(false)
  const file = useRef<HTMLInputElement>(null)
  function chat(method:string, params:Record<string,unknown>) {
    return request({action:'chat', method, params:{session:name, ...params}})
  }
  async function send(message = text, mode = sendMode, repeat = false) {
    if (question || (review && !arriving)) return
    if (!view?.model) { open('model'); return }
    if (disabled || !message.trim() || pending.current) return
    pending.current = true
    try {
      const request_id = (!repeat && sessionStorage.getItem(idKey)) || crypto.randomUUID()
      if (!repeat) sessionStorage.setItem(idKey,request_id)
      const ok = await chat('input.submit',{text:message,mode,request_id,
        ...(mode==='queue'?{}:{expected_run_id:run?.run_id})})
      if (ok && !repeat && sessionStorage.getItem(idKey)===request_id) edit('')
    } finally {
      pending.current = false
      requestAnimationFrame(()=>editor.current?.focus())
    }
  }
  async function attach(item?:File) {
    if (!item) return
    try {
      if (item.size > 12000) throw Error()
      const body = new TextDecoder('utf-8',{fatal:true}).decode(await item.arrayBuffer())
      if (body.includes('\0') || text.length + body.length > 16000) throw Error()
      if ((sessionStorage.getItem(key) ?? '') !== text) {
        setNotice('草稿有更新，请重新选择文件')
        return
      }
      edit(text+'\n【文本摘录 · '+item.name+'】\n'+body+'\n【摘录结束】\n')
      setNotice('已加入草稿，发送前请检查')
    } catch { setNotice('请选择 12 KB 以内的 UTF-8 文本') }
  }
  function open(next: Panel) {
    clear()
    setQuery('')
    if(next==='create')setTarget('')
    setPanel(next)
  }
  function edit(value: string) {
    sessionStorage.removeItem(idKey)
    setDrafts(old => ({ ...old, [key]: value }))
    if (value) sessionStorage.setItem(key, value)
    else sessionStorage.removeItem(key)
    setNotice('')
  }
  async function select(action: 'create' | 'switch', value: string) {
    if (busy || !live) return
    if (await request({ action, name: value })) {
      if(action==='create' && target)move(value,target)
      if(value!==route)remember()
      showFeed(false)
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
  const recent=[...new Set([...feed.map(item=>item.session),...sessions.slice().reverse()])]
    .filter(n=>!groups.some(g=>g.members.includes(n)))
  return <div className={collapsed ? 'layout compact' : 'layout'}>
    {!collapsed && <aside>
      <header data-tauri-drag-region>{toggle}</header>
      <button aria-current={!inFeed && !thread && name==='main'} disabled={disabled} onClick={()=>open('create')}><SquarePen/>新对话<kbd>⌘ N</kbd></button>
      <button disabled={disabled} onClick={()=>open('search')}><Search/>搜索<kbd>⌘ K</kbd></button>
      <button aria-current={inFeed} disabled={disabled} onClick={()=>navigate('')}><Activity/>活动{need>0 && <small className="attention">{need}</small>}</button>
      <button onClick={()=>open('tools')}><Boxes/>能力</button>
      <nav className="library">
        <h3>分组<button title="新建分组" aria-label="新建分组" onClick={()=>open('group')}><FolderPlus/></button></h3>
        {!groups.length && <button className="emptyGroup" onClick={()=>open('group')}><Plus/>新建分组</button>}
        {groups.map(g=><div className="group" key={g.name}>
          <div><Folder/><b>{g.name}</b><button aria-label={'在'+g.name+'中新建对话'} onClick={()=>{open('create');setTarget(g.name)}}><Plus/></button></div>
          {g.members.filter(n=>sessions.includes(n)).map(sessionRow)}
          {!g.members.length && <button className="emptyGroup" onClick={()=>saveGroups(groups.filter(other=>other!==g))}>移除空分组</button>}
        </div>)}
        <h3>最近对话</h3>{recent.map(sessionRow)}
      </nav>
      <button className="brand" aria-label="设置" onClick={() => open('settings')}><img src={logo}/>Penguin<Settings2 /></button>
    </aside>}
    <main>
      <header data-tauri-drag-region>{collapsed && toggle}
        <button aria-label="后退" disabled={disabled||!back.length} onClick={()=>navigate(back[back.length-1],-1)}><ChevronLeft/></button>
        <button aria-label="前进" disabled={disabled||!forward.length} onClick={()=>navigate(forward[forward.length-1],1)}><ChevronRight/></button>
        {!inFeed && group && <span>{group}　/</span>}
        <b>{inFeed?'活动':!thread && name==='main'?'新对话':label(name)}</b>
        <button className="right" aria-label="运行详情" aria-pressed={inspector} onClick={()=>inspect(!inspector)}><PanelRight/></button>
        <button aria-label="对话与设置" onClick={()=>open('settings')}><Ellipsis/></button>
      </header>
      {(!live || error) && !panel && <div className="banner" role="status">{error || status}
        {connection === 'offline' && <button onClick={() => request({action:'connect'})}><RefreshCw />重新连接</button>}
      </div>}
      {inFeed ? <Feed items={feed} truncated={!!view?.feed.truncated} disabled={disabled} select={navigateOne=>navigate(navigateOne)} folder={()=>open('folder')}/> :
      <article className={thread ? 'thread' : 'home'}>
        {thread && view ? <Thread key={name} view={view} disabled={disabled || !!review || !!question}
          repeat={message=>void send(message,'queue',true)}
          copy={async message=>{
            try { await navigator.clipboard.writeText(message); setNotice('回答已复制') }
            catch { setNotice('请选中回答并按 ⌘ C') }
          }}>
          {review && <Approval key={review.code} review={review} disabled={disabled} respond={chat}/>}
          {question && view.workspace && actions.includes('answer') &&
            <Clarify key={question.code} question={question} disabled={disabled} respond={chat}/>}
        </Thread> : <div className="hero"><img src={logo} alt="Penguin"/><h1>今天想一起做点什么？</h1></div>}
        {!!view?.queue.items.length && <div className="queue">{view.queue.items.map(item=>
          <footer key={item.input_id}>排队中 <b>{item.preview}</b>
            {item.withdrawal && <button disabled={disabled}
              onClick={()=>{
                if (item.withdrawal==='batch') { setWithdrawId(item.input_id); open('withdraw') }
                else void chat('input.withdraw',{input_id:item.input_id})
              }}>
              {item.withdrawal==='batch'?'整批撤回':'撤回'}</button>}</footer>)}
          {view.queue.resumable_batch_id && <button disabled={disabled}
            onClick={()=>chat('input.resume',{batch_id:view.queue.resumable_batch_id})}>继续队列</button>}</div>}
        {run && !actions.includes('pause') && !!actions.length && <footer className="controls">
          {Object.entries({resume:'继续',cancel:'停止',retry:'重试'}).map(([action,label])=>
            actions.includes(action) && <button key={action} disabled={disabled}
              onClick={()=>chat('run.'+action,{run_id:run.run_id})}>{label}</button>)}
        </footer>}
        <section className="composer">
          <textarea ref={editor} aria-label="对话草稿" disabled={!view||!!question} maxLength={131072} value={text}
            onKeyDown={e=>{
              if (e.key==='Enter' && !e.shiftKey && !e.nativeEvent.isComposing && e.keyCode!==229) {
                e.preventDefault()
                void send()
              }
            }}
            placeholder={question?'请先回答上方问题':review?'如果要调整修改内容，在这里补充要求…':arriving?'补充要求，或安排下一件事…':thread?'继续对话…':'想做点什么？也可以用 ＋ 插入文本…'} onChange={e=>edit(e.target.value)} />
          <footer>
            <button disabled={disabled||!!question} title="插入文本到草稿" aria-label="插入文本" onClick={()=>file.current?.click()}><Plus/></button>
            <button onClick={()=>open('folder')}><FolderOpen/>工作目录<ChevronDown/></button>
            <input type="file" hidden ref={file} accept=".txt,.md,.csv,.json" onChange={e=>{
              void attach(e.target.files?.[0])
              e.target.value=''
            }}/>
            <span>{notice}</span>
            {text && !arriving && <button title="清空草稿" aria-label="清空草稿" onClick={()=>edit('')}><Trash2/></button>}
            {arriving ? <select aria-label="发送方式" value={sendMode} disabled={!!review} onChange={e=>setMode(e.target.value)}>
              <option value="steer">补充当前要求</option><option value="interrupt">立即调整方向</option><option value="queue">排队执行</option>
            </select> : <button className="model" onClick={()=>open('model')} disabled={disabled}>{view?.model || '配置模型'}<ChevronDown/></button>}
            {actions.includes('pause') && <><button aria-label="暂停" disabled={disabled} onClick={()=>chat('run.pause',{run_id:run?.run_id})}><Pause/></button>
              <button aria-label="停止" disabled={disabled} onClick={()=>chat('run.cancel',{run_id:run?.run_id})}><Square/></button></>}
            <button className="copy" title="发送" aria-label="发送" disabled={disabled || !!question || (!!review && !arriving) || !text.trim()} onClick={()=>send()}><ArrowUp/></button>
          </footer>
        </section>
        <div className="hint">
          <button onClick={()=>open('tools')} className={review?'attention':''}><ShieldCheck/>
            {review?'发送补充要求会使上方审批失效':view?.workspace?'文件操作前询问':'仅聊天'}</button>
          {run?.status==='WAITING_USER' && !view?.workspace ? '请先启用工作区助手' :
            view?.controls.blocked_reason==='QUESTION_UNAVAILABLE' ? '问题已失效，请停止后重新发送。' :
            view?.controls.blocked_reason==='UNKNOWN_OPERATION' ? '操作结果未知，请先检查工作区文件。' : ''}
          {arriving ? <button className="right" onClick={()=>open('model')}>{view?.model}<ChevronDown/></button> :
            <button className="right" title={status} onClick={()=>open('runtime')}><HardDrive/>本机</button>}
        </div>
        {!thread && !text && <div className="prompts">{prompts.map(([Icon, title, template]) =>
          <button key={title} disabled={!view || busy} onClick={() => { edit(template); editor.current?.focus() }}><Icon />{title}</button>)}</div>}
      </article>}
    </main>
    {inspector && <section className="inspector">
      <header>运行详情<button aria-label="关闭详情" onClick={()=>inspect(false)}><X/></button></header>
      <p>{status}</p><b>{label(name)}</b>
      <dl><dt>模型</dt><dd>{view?.model||'未配置'}</dd><dt>排队输入</dt><dd>{view?.snapshot.pending_inputs.length??0}</dd>
        <dt>最近执行</dt><dd>{run?.status||'暂无'}</dd><dt>Token</dt><dd>{run?.tokens??0}</dd></dl>
      <button onClick={()=>open('folder')}><FolderOpen/>工作目录</button>
      <button onClick={()=>open('runtime')}><Activity/>运行状态</button>
    </section>}
    {panel && <Dialog title={{group:'新建分组',move:'移动对话',tools:'能力',create:'新对话',search:'搜索对话',withdraw:'撤回整批输入？',model:'模型配置',settings:'设置',runtime:'运行状态',folder:'工作目录'}[panel]} close={() => open(null)}>
      {panel==='group' && <form onSubmit={e=>{
        e.preventDefault()
        if(!query.trim()||groups.some(g=>g.name===query.trim()))return
        saveGroups([...groups,{name:query.trim(),members:[]}]);open(null)
      }}><input aria-label="分组名称" value={query} placeholder="例如旅行计划" maxLength={40} onChange={e=>setQuery(e.target.value)}/>
        <p>分组只整理对话，不会更改工作目录或访问权限。</p>
        <footer><button className="primary" disabled={!query.trim()||groups.some(g=>g.name===query.trim())}>创建分组</button></footer></form>}
      {panel==='move' && <nav>{['',...groups.map(g=>g.name)].map(g=><button key={g} onClick={()=>{move(name,g);open(null)}}>
        <Folder/>{g||'最近对话'}{g===(group||'')&&<Check/>}</button>)}</nav>}
      {panel==='tools' && <><p>{view?.workspace?'已开启工作区助手':'当前仅聊天，工具已关闭。'}</p>
        <dl><dt>查找、搜索与读取文本</dt><dd>{view?.workspace?'逐次审批':'关闭'}</dd>
          <dt>新建与修改文件</dt><dd>{view?.workspace?'逐次审批':'关闭'}</dd><dt>执行计划与澄清</dt><dd>{view?.workspace?'已开启':'关闭'}</dd></dl>
        <footer><button onClick={()=>open('model')}>配置模型与权限</button></footer></>}
      {(panel === 'search'  || panel === 'create') && <form onSubmit={event => {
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
      {panel === 'withdraw' && <><p>同一批次的全部消息都会从队列中移除。</p>
        <footer><button onClick={()=>open(null)}>取消</button>
          <button className="primary" disabled={disabled} onClick={async()=>{
            if (await chat('input.withdraw',{input_id:withdrawId,whole_batch:true})) open(null)
          }}>确认整批撤回</button></footer></>}
      {panel === 'model' && <Models workspace={!!view?.workspace} model={view?.model} busy={disabled} apply={async(url,model,key,workspace,saved)=>{
        if (await request({action:'configure',url,model,key,workspace,saved})) open(null)
      }}/>}
      {panel==='settings' && !inFeed && text && <button onClick={async()=>{
        try { await navigator.clipboard.writeText(text);open(null);setNotice('已复制草稿') }
        catch { open(null);requestAnimationFrame(()=>editor.current?.select());setNotice('按 ⌘ C 复制') }
      }}><Copy/>复制草稿</button>}
      {panel==='settings' && !inFeed && <button disabled={disabled} onClick={()=>open('move')}><Folder/>移动对话</button>}
      {panel==='settings' && <button onClick={()=>open('runtime')}><Activity/>运行状态</button>}
      {panel === 'settings' && <button onClick={()=>open('model')}><Settings2/>模型配置</button>}
      {panel === 'settings' && <div className="themes">{themes.map(([id, title, Icon]) =>
        <button key={id} aria-pressed={id === theme} onClick={() => setTheme(id)}><Icon/>{title}{id === theme && <Check/>}</button>)}</div>}
      {panel === 'runtime' && <>
        <p>{status} · {live ? 'App Server v2' : '等待重新同步'}</p>
        {live && view && <dl><dt>模型</dt><dd>{view.status.online ? '已配置' : '未连接'}</dd>
          <dt>本地对话</dt><dd>{sessions.length}</dd><dt>事件订阅</dt><dd>{view.status.subscriptions}</dd>
          <dt>当前对话排队输入</dt><dd>{view.snapshot.pending_inputs.length}</dd>
          <dt>最近前台执行</dt><dd>{view.snapshot.foreground?.status ?? '暂无'}</dd></dl>}
        <footer><button onClick={() => request({action:'connect'})} disabled={connection==='starting'}><RefreshCw />{live ? '重新同步' : '重新连接'}</button>
          <button onClick={() => location.reload()}>重新载入窗口</button></footer>
      </>}
      {panel === 'folder' && <><p>当前本地服务使用以下目录。切换对话或移动分组不会改变文件访问范围。</p>
        <code>~/Library/Application Support/local.penguin.desktop/Workspace</code>
        <p>{view?.workspace?'请只放入愿意交给助手处理的文本文件。':'可在模型配置中启用工作区助手。'}</p>
        <dl><dt>对话分组</dt><dd>{group||'未分组'}</dd><dt>文件修改</dt><dd>{view?.workspace?'修改前询问':'未授权'}</dd></dl>
        <footer><button onClick={async()=>{
          try { await invoke('open_workspace'); open(null) }
          catch { open(null); setNotice('无法打开工作目录') }
        }}>在访达中打开</button></footer></>}
      {error && <p role="alert">{error}</p>}
    </Dialog>}
  </div>
}

createRoot(document.getElementById('root')!).render(<App/>)
