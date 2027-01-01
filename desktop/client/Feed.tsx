import { useState } from 'react'
import { CheckCircle2, CirclePause, CircleHelp, ChevronRight, LoaderCircle, ShieldQuestion, History } from 'lucide-react'

export type Entry={session:string;run_id:string|null;approval:boolean;queued:number;status:string;phase:string|null;updated:number|null}
const tabs=['全部','需要处理','进行中','已暂停','历史']
export function category(item:Entry){
  if(item.approval||item.status==='WAITING_USER') return 1
  if(['RUNNING','PAUSING','CANCELLING'].includes(item.status)||item.queued) return 2
  if(['PAUSED','INTERRUPTED'].includes(item.status))return 3
  return 4
}
export const label=(name:string)=>name==='main'?'默认对话':name
const states:Record<string,string>={RUNNING:'正在执行',PAUSING:'正在暂停',CANCELLING:'正在停止',PAUSED:'已暂停',
  WAITING_USER:'等待回答',CANCELLED:'已停止',COMPLETED:'已完成',INTERRUPTED:'已中断',FAILED:'执行失败',PENDING:'等待执行'}
export function Feed({items,disabled,select,folder,truncated}:{
  items:Entry[];disabled:boolean;select:(name:string)=>void;folder:()=>void;truncated:boolean
}){
  const [tab,setTab]=useState(0)
  const count=items.filter(e=>category(e)===1).length
  const shown=items.filter(e=>!tab||category(e)===tab)
  return <article className="feed">
    <header><h1>活动</h1><button onClick={folder}>工作目录</button></header>
    <div className="tabs">{tabs.map((title,i)=><button key={i} aria-pressed={tab===i} onClick={()=>setTab(i)}>
      {title}{i===1 && !!count && ' '+count}</button>)}</div>
    {!shown.length && <div className="empty"><History/><b>{tab?'此分类中暂无活动':'还没有活动'}</b>
      <p>这里会显示每个对话最近一次执行的状态。</p></div>}
    {tabs.map((title,i)=>{
      const rows=shown.filter(item=>category(item)===i)
      if (!rows.length) return null
      return <section key={i}><h3>{title}</h3>{rows.map(item=>{
        const Icon=item.approval?ShieldQuestion:i===1?CircleHelp:i===2?LoaderCircle:i===3?CirclePause:CheckCircle2
        return <button key={item.session} disabled={disabled} className={'feedRow g'+i} onClick={()=>select(item.session)}>
          <Icon/><div><b>{label(item.session)}</b>
            <small>{item.approval?'等待审批':states[item.status]||'查看状态'}{item.queued>0 && ' · '+item.queued+' 条排队输入'}</small></div>
          <small>{item.updated?new Date(item.updated*1000).toLocaleString('zh-CN',{month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit'}):''}</small>
          <span>{item.approval?'查看请求':i===1?'去回答':i===4?'查看结果':'查看进度'}</span><ChevronRight/>
        </button>
      })}</section>
    })}
    {truncated && <p>当前显示前 500 个活跃或近期对话。</p>}
  </article>
}
