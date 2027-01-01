import logo from './penguin.svg'
import { memo, type ReactNode, useEffect, useRef } from 'react'
import Markdown from 'react-markdown'
import gfm from 'remark-gfm'
import highlight from 'rehype-highlight'
import { Copy, RotateCcw } from 'lucide-react'
import { ActivityLog } from './Activity'
import type { useRuntime } from './runtime'

type View = NonNullable<ReturnType<typeof useRuntime>['view']>
const Answer = memo(({text}:{text:string}) =>
  <div className="answer"><Markdown skipHtml remarkPlugins={[gfm]} rehypePlugins={[highlight]}
    components={{ img: ({alt}) => <span>{alt}</span>, a: ({children, href}) => <span>{children} {href}</span> }}>
    {text}
  </Markdown></div>)

const labels:Record<string,string> = {
  WAITING_USER:'等待补充信息', RUNNING:'正在执行…', PAUSING:'正在暂停', PAUSED:'已暂停', INTERRUPTED:'执行中断',
  CANCELLED:'已停止', CANCELLING:'正在停止', FAILED:'生成失败，请检查模型和网络设置',
}
export function Thread({view, copy, repeat, disabled, children}:{
  children:ReactNode; view:View; copy:(s:string)=>void; repeat:(s:string)=>void; disabled:boolean
}) {
  const box = useRef<HTMLDivElement>(null)
  const follow = useRef(true)
  const {turns,prompt,preview} = view.history
  const run = view.snapshot.foreground
  const byline=<div className="byline"><img src={logo} alt=""/>Penguin</div>
  const detail=view.activity && view.activity.run_id===run?.run_id && <ActivityLog key={run.run_id} activity={view.activity}/>
  const focus=view.snapshot.approval?.code || view.question?.code
  useEffect(()=>{follow.current=true},[focus])
  useEffect(() => {
    if (box.current && follow.current) box.current.scrollTop = box.current.scrollHeight
  },[turns.length,prompt,preview?.text,run?.status,focus,view.activity?.operations.length])
  return <div className="messages" ref={box} onScroll={e=>{
    const el = e.currentTarget
    follow.current = el.scrollHeight - el.scrollTop - el.clientHeight < 60
  }}>
    {turns.map((m,i)=><section key={m.id}>
      <p className="user">{m.question}</p>
      {byline}
      {m.run_id && m.run_id===run?.run_id && detail}
      <Answer text={m.answer}/>
      <footer><button aria-label="复制回答" title="复制回答" onClick={()=>copy(m.answer)}><Copy/></button>
        {i===turns.length-1 && m.run_id===run?.run_id && run?.status==='COMPLETED' &&
          !view.activity?.operations.length && !prompt && <button disabled={disabled} title="将问题作为新一轮发送"
          onClick={()=>repeat(m.question)}><RotateCcw/>再问一次</button>}</footer>
    </section>)}
    {prompt && <p className="user">{prompt}</p>}
    {run && !turns.some(t=>t.run_id===run.run_id) && <>{byline}{detail}</>}
    {preview && run?.run_id===preview.run_id && run.status==='RUNNING' && <p>{preview.text}</p>}
    {run && <p className="runInfo">{view.snapshot.approval ? '等待审批' : labels[run.status] ?? (run.status==='COMPLETED'?'已完成':run.status)}
      {run.tokens>0 && (run.status==='RUNNING'?' · 预估 ':' · ')+run.tokens.toLocaleString()+' tokens'}</p>}
    {children}
  </div>
}
