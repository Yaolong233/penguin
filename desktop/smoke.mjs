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
const chat = process.argv.includes('--chat')
let release
const seen = new Promise(resolve => { release = resolve })
const mock = createServer(async (req, res) => {
  let data = ''
  for await (const chunk of req) data += chunk
  assert.equal(req.url, '/v1/chat/completions')
  assert.equal(req.headers.authorization, 'Bearer fake-key')
  assert.equal(JSON.parse(data).tools, undefined)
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
  key:'fake-key',model:'mock'})+'\n')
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
  const session = 'main'
  const hello = await call('initialize', { protocol_version: 2 })
  assert.equal(hello.protocol_version, 2)
  assert(!hello.methods.includes('task.submit'))
  const initial = await call('runtime.snapshot', { session })
  assert(!('tasks' in initial))
  const { cursor } = initial
  await call('events.subscribe', { session, cursor })
  if (chat) {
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
