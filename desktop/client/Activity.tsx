import { useEffect, useState } from 'react'
import { ShieldCheck, MessageCircleQuestion } from 'lucide-react'

export type Review = {
  run_id:string; code:string; tool:string; preview:string; side_effect:boolean; remaining_seconds:number
  file_diff:null | {path:string; start_line:number; before_bytes:number; after_bytes:number; removed:string[]; added:string[]}
}
export type Question = {run_id:string; code:string; question:string; options:string[]; expires:number}
export type Activity = {
  run_id:string; version:number; truncated:boolean
  plan:{text:string; evidence:boolean; blocked:string}[]
  operations:{operation_id:string; tool:string; path:string|null; state:string; decision:string|null}[]
}
type Respond = (method:string, params:Record<string,unknown>)=>Promise<boolean>
const tools:Record<string,string> = {
  find_files:'查找文件', search_text:'搜索文本', read_file:'读取文件', create_file:'新建文件',
  edit_file:'修改文件', update_plan:'更新计划', ask_user:'请求澄清',
}
const states:Record<string,string> = {
  SUCCEEDED:'已完成', WAITING:'待审批', RUNNING:'执行中', PENDING:'待执行', REJECTED:'已拒绝',
  EXPIRED:'已过期', CANCELLED:'已取消', FAILED:'失败', SKIPPED:'已跳过', BLOCKED:'已阻止',
  INVALID:'参数无效', OVERSIZE:'预览过大', SUPERSEDED:'已失效', UNKNOWN:'结果待核实',
}
export function ActivityLog({activity}:{activity:Activity}) {
  const {operations,plan} = activity
  if (!operations.length && !plan.length) return null
  return <div className="activity">
    {!!plan.length && <details open>
      <summary>执行计划 · {plan.filter(step=>step.evidence).length}/{plan.length} 项有证据</summary>
      {plan.map((step,i)=><div key={i}><small>{step.evidence?'有证据':step.blocked?'受阻':'待核验'}</small>
        <span>{step.text}{step.blocked && ' · '+step.blocked}</span></div>)}
    </details>}
    <details>
      <summary>执行记录 · {activity.truncated?'最近 ':''}{operations.length} 次工具调用</summary>
      {operations.map(op=><div key={op.operation_id}>
        <small>{tools[op.tool] || op.tool}</small><span>{op.path}</span>
        <small>{op.decision==='APPROVED' && '已允许 · '}{states[op.decision || ''] || states[op.state] || '待核实'}</small>
      </div>)}
    </details>
  </div>
}

export function Approval({review,disabled,respond}:{review:Review;disabled:boolean;respond:Respond}) {
  const {run_id,code,remaining_seconds,file_diff:diff} = review
  // Consecutive approvals can replace one another under the pointer.
  const [ready,setReady] = useState(false)
  useEffect(()=>{
    const timer = window.setTimeout(()=>setReady(true),650)
    return ()=>clearTimeout(timer)
  },[code])
  const decide = (allow:boolean)=>respond('run.decide',{run_id,code,allow})
  return <section className="decision" aria-label="工具审批">
    <strong><ShieldCheck/>{tools[review.tool] || review.tool} · 需要你的允许
      <small>剩余 {Math.ceil(remaining_seconds)} 秒</small></strong>
    <div className="inspection">
      {diff ? <>
        <b>{diff.path}</b><small>+{diff.added.length}　−{diff.removed.length}　·　{diff.before_bytes} → {diff.after_bytes} 字节</small>
        <pre>{diff.removed.map((line,i)=><span className="removed" key={i}><em>{diff.start_line+i}</em>− {line}</span>)}
          {diff.added.map((line,i)=><span className="added" key={i}><em>{diff.start_line+i}</em>+ {line}</span>)}</pre>
        <details><summary>完整请求</summary><pre>{review.preview}</pre></details>
      </> : <pre>{review.preview}</pre>}
    </div>
    <footer>{review.side_effect?'将修改工作区文件':'读取结果会提供给当前模型'}
      <button disabled={disabled} onClick={()=>decide(false)}>拒绝</button>
      <button className="primary" disabled={disabled || !ready || remaining_seconds<=0} onClick={()=>decide(true)}>仅允许这一次</button>
    </footer>
  </section>
}

export function Clarify({question:q,disabled,respond}:{question:Question;disabled:boolean;respond:Respond}) {
  const [answer,setAnswer] = useState('')
  return <form className="decision" onSubmit={e=>{
    e.preventDefault()
    if (!disabled && answer.trim()) void respond('question.answer',{run_id:q.run_id,code:q.code,text:answer.trim()})
  }}>
    <strong><MessageCircleQuestion/>需要你补充信息</strong>
    <div className="inspection">{q.question}
      <div className="choices">{q.options.map((choice,i)=>
        <button key={i} type="button" aria-pressed={choice===answer} onClick={()=>setAnswer(choice)}>{choice}</button>)}</div>
    </div>
    <input aria-label="澄清回答" value={answer} placeholder="输入回答，不要填写密码或密钥" onChange={e=>setAnswer(e.target.value)}/>
    <footer>回答只用于澄清，不会授予权限<button className="primary" disabled={disabled || !answer.trim()}>回答并继续</button></footer>
  </form>
}
