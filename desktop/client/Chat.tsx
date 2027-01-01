import { memo, useEffect, useRef } from 'react'
import Markdown from 'react-markdown'
import gfm from 'remark-gfm'
import highlight from 'rehype-highlight'
import { Copy, RotateCcw } from 'lucide-react'
import type { useRuntime } from './runtime'

type View = NonNullable<ReturnType<typeof useRuntime>['view']>
const Answer = memo(({text}:{text:string}) =>
  <div className="answer"><Markdown skipHtml remarkPlugins={[gfm]} rehypePlugins={[highlight]}
    components={{ img: ({alt}) => <span>{alt}</span>, a: ({children, href}) => <span>{children} {href}</span> }}>
    {text}
  </Markdown></div>)

const labels:Record<string,string> = {
  RUNNING:'正在回答…', PAUSING:'正在暂停', PAUSED:'已暂停', INTERRUPTED:'执行中断',
  CANCELLED:'已停止', CANCELLING:'正在停止', FAILED:'生成失败，请检查模型和网络设置',
}
export function Thread({view, copy, repeat, disabled}:{
  view:View; copy:(s:string)=>void; repeat:(s:string)=>void; disabled:boolean
}) {
  const box = useRef<HTMLDivElement>(null)
  const follow = useRef(true)
  const {turns,prompt,preview} = view.history
  const run = view.snapshot.foreground
  useEffect(() => {
    if (box.current && follow.current) box.current.scrollTop = box.current.scrollHeight
  },[turns.length,prompt,preview?.text,run?.status])
  return <div className="messages" ref={box} onScroll={e=>{
    const el = e.currentTarget
    follow.current = el.scrollHeight - el.scrollTop - el.clientHeight < 60
  }}>
    {turns.map((m,i)=><section key={m.id}>
      <p className="user">{m.question}</p>
      <Answer text={m.answer}/>
      <footer><button aria-label="复制回答" title="复制回答" onClick={()=>copy(m.answer)}><Copy/></button>
        {i===turns.length-1 && !prompt && <button disabled={disabled} title="将问题作为新一轮发送"
          onClick={()=>repeat(m.question)}><RotateCcw/>再问一次</button>}</footer>
    </section>)}
    {prompt && <p className="user">{prompt}</p>}
    {preview && run?.run_id===preview.run_id && run.status==='RUNNING' && <p>{preview.text}</p>}
    {run && <p className="runInfo">{labels[run.status] ?? (run.status==='COMPLETED'?'已完成':run.status)}
      {run.tokens>0 && (run.status==='RUNNING'?' · 预估 ':' · ')+run.tokens.toLocaleString()+' tokens'}</p>}
  </div>
}

export function ModelForm({model, busy, save}:{
  model?:string|null; busy:boolean; save:(url:string,model:string,key:string)=>void
}) {
  return <form autoComplete="off" onSubmit={e=>{
    e.preventDefault()
    const data = new FormData(e.currentTarget)
    save(String(data.get('endpoint')),String(data.get('model')),String(data.get('token')))
  }}>
    <p>支持 OpenAI 兼容的 Chat Completions 接口。发送时，当前对话上下文会提供给所选服务。</p>
    <label>接口地址<input name="endpoint" type="url" required placeholder="https://api.openai.com/v1"/></label>
    <label>模型名<input name="model" required placeholder="填写服务商提供的模型 ID"/></label>
    <label>API Key<input name="token" type="password" autoComplete="off" placeholder="本机服务可留空"/></label>
    <p>例如本机 Ollama 可填 http://localhost:11434/v1。配置仅本次运行有效，首次发送时验证。</p>
    <footer>{model && <button type="button" disabled={busy} onClick={()=>save('','','')}>断开模型</button>}
      <button className="primary" disabled={busy}>应用配置</button></footer>
  </form>
}
