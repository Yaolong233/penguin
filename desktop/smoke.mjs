// Exercise the staged or bundled interpreter without the user's Python or model configuration.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { createServer } from 'node:http'
import { setTimeout as delay } from 'node:timers/promises'
import { once } from 'node:events'
import { mkdtempSync, rmSync, writeFileSync, readFileSync, readdirSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { resolve, join } from 'node:path'
import { createInterface } from 'node:readline'

const runtime = resolve(process.argv[2] || 'src-tauri/runtime')
const probe = process.argv.includes('--probe')
const home = mkdtempSync(join(tmpdir(), 'penguin-probe-'))
if (probe) writeFileSync(join(home, 'sample.md'), 'PENGUIN-42')
const workspace = process.argv.includes('--workspace-test')
const chat = workspace || process.argv.includes('--chat')
let tool
let sequence = 0
let release
const seen = new Promise(resolve => { release = resolve })
const mock = createServer(async (req, res) => {
  let data = ''
  for await (const chunk of req) data += chunk
  assert.equal(req.url, '/v1/chat/completions')
  assert.equal(req.headers.authorization, 'Bearer fake-key')
  if (JSON.parse(data).model==='connection-check') {
    assert.deepEqual(JSON.parse(data).messages,[{role:'user',content:'Reply OK'}])
    assert.equal(JSON.parse(data).tools,undefined)
    res.writeHead(401)
    res.end()
    return
  }
  if (workspace) {
    const names = (JSON.parse(data).tools || []).map(t=>t.function.name)
    assert(names.every(name=>['find_files','search_text','read_file','create_file','edit_file','ask_user','update_plan'].includes(name)))
    if (tool) {
      const [name, args] = tool
      tool = null
      assert(names.includes(name), names.join(','))
      const fn = {name, arguments:JSON.stringify(args)}
      const message = {role:'assistant',content:null,tool_calls:[{id:'tool'+(++sequence),type:'function',function:fn}]}
      res.writeHead(200, {'Content-Type':'application/json'})
      res.end(JSON.stringify({choices:[{message,finish_reason:'tool_calls'}]}))
      return
    }
  } else assert.equal(JSON.parse(data).tools, undefined)
  res.writeHead(200, {'Content-Type':'text/event-stream'})
  for (const delta of [{reasoning_content:'PRIVATE'}, {content:'Hello'}, {content:' Penguin'}]) {
    res.write('data: ' + JSON.stringify({choices:[{index:0,delta}]}) + '\n\n')
    if (delta.content === 'Hello') await seen
  }
  res.end('data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
})
if (chat) await new Promise(resolve => mock.listen(0,'127.0.0.1',resolve))
const child = spawn(
  join(runtime, 'bin/python3.11'),
  [
    '-I',
    '-S',
    '-B',
    join(runtime, probe ? 'probe.py' : 'launch.py'),
    '--workspace',
    home,
    '--database',
    join(home, 'test.sqlite3'),
    ...(chat ? ['--online'] : []),
    ...(probe ? ['--online', '--require-approval', 'read_file'] : []),
  ],
  { cwd: home, env: { HOME: home }, stdio: ['pipe', 'pipe', 'inherit'] },
)
if (chat) child.stdin.write(JSON.stringify({url:'http://127.0.0.1:'+mock.address().port+'/v1',
  key:'fake-key',model:'mock',workspace})+'\n')
const timeout = setTimeout(() => child.kill(), 15000)
const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]()
const events = []
const exit = once(child, 'exit')
let id = 0
async function read() {
  const line = await lines.next()
  assert(!line.done, 'Python exited before completing the probe')
  const frame = JSON.parse(line.value)
  if (frame.method === 'events.item') events.push(frame.params.event)
  return frame
}
async function call(method, params = {}) {
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: ++id, method, params }) + '\n')
  for (;;) {
    const result = await read()
    if (result.method) continue
    assert.equal(result.id, id)
    assert.equal(result.error, undefined)
    return result.result
  }
}
async function waitFor(kind, state) {
  while (!events.some((e) => e.kind === kind && e.state === state)) await read()
}
try {
  if (chat && !workspace) {
    const check = spawn(join(runtime,'bin/python3.11'),['-I','-S','-B',join(runtime,'launch.py'),'--online','--check'],
      {cwd:home,env:{HOME:home},stdio:['pipe','ignore','inherit'],timeout:18000})
    const done = once(check,'exit')
    check.stdin.end(JSON.stringify({url:'http://127.0.0.1:'+mock.address().port+'/v1',model:'connection-check',key:'fake-key'})+'\n')
    assert.equal((await done)[0],13)
  }
  const session = 'main'
  const hello = await call('initialize', { protocol_version: 2 })
  assert.equal(hello.protocol_version, 2)
  assert(!hello.methods.includes('task.submit'))
  const initial = await call('runtime.snapshot', { session })
  assert(!('tasks' in initial))
  const { cursor } = initial
  await call('events.subscribe', { session, cursor })
  if (workspace) {
    release()
    const path = 'note.md'
    const content = 'PRIVATE_FILE'
    async function start(name,args) {
      events.length = 0
      tool = [name,args]
      const {run_id} = await call('input.submit',{session,text:name,request_id:name})
      return {session,run_id}
    }
    for (const [name,args,allow] of [['create_file',{path,content},true],['edit_file',{path,old:content,new:'changed'},false],
        ['read_file',{path},true]]) {
      const target = await start(name,args)
      await waitFor('approval','WAITING')
      const {approval} = await call('runtime.snapshot',{session})
      assert.equal(approval.tool,name)
      const feed=await call('activity.list')
      assert.equal(feed.items[0].approval,true)
      assert(!JSON.stringify(feed).includes(approval.code))
      assert.equal(approval.run_id,target.run_id)
      if (name !== 'read_file') assert(approval.file_diff?.added.length)
      await call('run.decide',{...target,code:approval.code,allow})
      await waitFor('delivery','PENDING')
      assert.equal(readFileSync(join(home,path),'utf8'),content)
      const log = await call('run.activity',target)
      assert(!JSON.stringify(log).includes(content))
      assert.equal(log.operations.at(-1).decision,allow?'APPROVED':'REJECTED')
      if (allow) assert.equal(log.operations.at(-1).path,path)
      await call('delivery.ack',{session,delivery_id:target.run_id})
    }
    const target = await start('ask_user',{question:'去哪儿？',options:'上海|南京'})
    await waitFor('run','WAITING_USER')
    const question = await call('question.pending',target)
    assert.equal(question.options.length,2)
    await call('question.answer',{...target,code:question.code,text:'上海',request_id:'answer'})
    await waitFor('run','COMPLETED')
    assert.equal(await call('question.pending',target),null)
    const plan = await start('update_plan',{version:0,steps:JSON.stringify([{id:'check',text:'核对文件'}])})
    await waitFor('run','INTERRUPTED')
    const pending = await call('run.activity',plan)
    assert.equal(pending.version,1)
    assert.equal(pending.plan[0].evidence,false)
    assert.equal(pending.plan[0].text,'核对文件')
    assert((await call('run.controls',plan)).actions.includes('resume'))
    await call('run.cancel',plan)
    console.log('Workspace · diff · accept · deny · read · clarification · missing evidence')
  } else if (chat) {
    const request = {session,text:'hello',request_id:'first',mode:'queue'}
    const {run_id} = await call('input.submit',request)
    assert(run_id)
    assert.equal((await call('input.submit',request)).run_id,run_id)
    const queued = await call('input.submit',{...request,request_id:'second'})
    await call('input.withdraw',{session,input_id:queued.input_id})
    let preview = false
    for (;;) {
      const thread = await call('session.thread',{session})
      assert(!JSON.stringify(thread).includes('PRIVATE'))
      if (thread.preview?.text === 'Hello') { preview = true; release() }
      if (!thread.busy) {
        assert.equal(thread.turns.length,1)
        assert.equal(thread.turns[0].answer,'Hello Penguin')
        assert.equal(thread.turns[0].run_id,run_id)
        break
      }
      if (!thread.turns.length) assert.equal(thread.prompt,'hello')
      await delay(40)
    }
    assert(preview)
    assert(await call('delivery.ack',{session,delivery_id:run_id}))
    assert.deepEqual((await call('runtime.snapshot',{session})).pending_deliveries,[])
    console.log('Chat · stream · queue · replay · delivery')
  } else if (!probe) {
    assert.equal(hello.online, false)
    assert.equal((await call('runtime.status')).subscriptions, 1)
    assert.equal(await call('session.create', { name: '旅行计划' }), '旅行计划')
    assert.equal((await call('session.list')).current, '旅行计划')
    assert.deepEqual(await call('session.history', { session: '旅行计划' }), [])
    assert.equal(await call('session.switch', { session }), session)
    assert.deepEqual((await call('session.list')).sessions, ['main', '旅行计划'])
  } else {
    const { input_id, run_id } = await call('input.submit', { session, text: 'verify', request_id: 'one' })
    await waitFor('approval', 'WAITING')
    const { approval, foreground } = await call('runtime.snapshot', { session })
    assert(input_id && run_id)
    assert.equal(foreground.run_id, run_id)
    assert.equal(approval.run_id, run_id)
    assert(!('task_id' in approval))
    await call('run.decide', { session, code: approval.code, run_id, allow: true })
    await waitFor('delivery', 'PENDING')
    assert.match((await call('session.history', { session })).at(-1).content, /PENGUIN-42/)
    assert.equal((await call('run.get', { session, run_id })).status, 'COMPLETED')
    assert(await call('delivery.ack', { session, delivery_id: run_id }))
    await waitFor('delivery', 'ACKED')
    assert(events.some(e => e.kind === 'run'))
    assert(events.every(e => e.kind !== 'task' && !('task_id' in e)))
  }
  await call('shutdown')
  assert.equal((await exit)[0], 0)
  if (chat) {
    for (const file of readdirSync(home).filter(p => p.startsWith('test.sqlite3'))) {
      assert(!readFileSync(join(home, file)).includes('fake-key'))
    }
  }
  console.log(probe ? 'Probe · read approved · result acknowledged' : 'Penguin · local sessions · clean shutdown')
} finally {
  if (chat) { release(); mock.close() }
  clearTimeout(timeout)
  if (child.exitCode === null) child.kill()
  rmSync(home, { recursive: true, force: true })
}
