import { useState } from 'react'
import { invoke } from '@tauri-apps/api/core'
import { Check, KeyRound, Trash2 } from 'lucide-react'

const providers = [
  ['DeepSeek','https://api.deepseek.com',''],
  ['OpenAI','https://api.openai.com/v1',''],
  ['Ollama','http://localhost:11434/v1',''],
  ['自定义','',''],
]
type Saved = {id:string; url:string; model:string}
const storage = 'penguin.models.v1'
export function Models({busy,model,workspace,apply}:{
  busy:boolean; model?:string|null; workspace:boolean
  apply:(url:string,model:string,key:string,workspace:boolean,saved?:string)=>Promise<void>
}) {
  const [entries,setEntries]=useState<Saved[]>(()=>JSON.parse(localStorage.getItem(storage) || '[]'))
  const [picked,pick]=useState<Saved>()
  const [endpoint,setEndpoint]=useState('')
  const [name,setName]=useState('')
  const [token,setToken]=useState('')
  const [tools,setTools]=useState(workspace)
  const [working,work]=useState(false)
  const [message,show]=useState('')
  const [remove,confirm]=useState(false)
  const disabled=busy || working
  const url=endpoint.trim()
  const valid=!!url && !!name.trim()
  function load(url:string, model:string, row?:Saved){
    setEndpoint(url);setName(model);setToken('');pick(row);show('');confirm(false)
  }
  function store(next:Saved[]){
    localStorage.setItem(storage,JSON.stringify(next))
    setEntries(next)
  }
  async function perform(action:'test'|'save'|'delete'){
    work(true);show('')
    try {
      const id=action==='save'?crypto.randomUUID():picked?.id
      await invoke('model_profile',{action,url,model:name.trim(),key:token,id:id??null})
      if(action==='save' && id){
        const row={id,url,model:name.trim()}
        store([...entries,row]);load(url,row.model,row);show('已保存到本机钥匙串')
      } else if(action==='delete'){
        store(entries.filter(row=>row.id!==id));load('','');show('已删除保存项。当前连接可单独断开。')
      } else show('测试成功，已收到模型回复')
    } catch(e){ show(String(e)) } finally { work(false) }
  }
  return <form className="models" autoComplete="off" onSubmit={e=>{
    e.preventDefault()
    if(valid && !disabled) void apply(url,name.trim(),token,tools,picked?.id)
  }}>
    <fieldset disabled={disabled}>
      {!!entries.length && <label>已保存的模型<select value={picked?.id||''} onChange={e=>{
        const row=entries.find(item=>item.id===e.target.value)
        load(row?.url||'',row?.model||'',row)
      }}><option value="">新配置</option>{entries.map(item=>
        <option value={item.id} key={item.id}>{item.model} · {item.url}</option>)}</select></label>}
      {!picked && <div className="presets">{providers.map(([title,base,model])=>
        <button type="button" key={title} aria-pressed={base===url} onClick={()=>load(base,model)}>{title}</button>)}</div>}
      <label>接口地址<input required type="url" value={endpoint} readOnly={!!picked}
        placeholder="兼容 Chat Completions 的基础地址" onChange={e=>{setEndpoint(e.target.value);setToken('');show('')}}/></label>
      <label>模型名<input required value={name} readOnly={!!picked} placeholder="填写服务商提供的模型 ID"
        onChange={e=>{setName(e.target.value);show('')}}/></label>
      {!picked && <label>API Key<input type="password" value={token} autoComplete="off" placeholder="本机服务可留空"
        onChange={e=>{setToken(e.target.value);show('')}}/></label>}
      <label className="permission"><input type="checkbox" checked={tools} onChange={e=>setTools(e.target.checked)}/>启用工作区助手（所有对话）</label>
      <p>文件操作逐次审批。发送消息时，对话上下文和获准读取的内容会交给所选模型。测试只发送“Reply OK”，可能产生少量费用。</p>
      <div className="profileActions">
        <button type="button" disabled={!valid} onClick={()=>perform('test')}>测试连接</button>
        {picked ? <button type="button" onClick={()=>remove?perform('delete'):confirm(true)}><Trash2/>{remove?'确认从钥匙串删除':'删除保存项'}</button> :
          <button type="button" disabled={!valid} onClick={()=>perform('save')}><KeyRound/>保存到钥匙串</button>}
      </div>
      <small role="status">{working?'处理中…':message || (picked?'已选择保存项，可测试或直接应用。':'仅应用不保存，退出后需要重新配置。')}</small>
      <footer>{model && <button type="button" onClick={()=>apply('','','',false)}>断开模型</button>}
        <button className="primary" disabled={!valid}><Check/>应用配置</button></footer>
    </fieldset>
  </form>
}
