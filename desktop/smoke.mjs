// Exercise the staged or bundled interpreter without the user's Python or model configuration.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { resolve, join } from 'node:path'
import { createInterface } from 'node:readline'

const runtime = resolve(process.argv[2] || 'src-tauri/runtime')
const probe = process.argv.includes('--probe')
const home = mkdtempSync(join(tmpdir(), 'penguin-probe-'))
if (probe) writeFileSync(join(home, 'sample.md'), 'PENGUIN-42')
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
    ...(probe ? ['--online', '--require-approval', 'read_file'] : []),
  ],
  { cwd: home, env: { HOME: home }, stdio: ['pipe', 'pipe', 'inherit'] },
)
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
  if (!probe) {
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
  console.log(probe ? 'Probe · read approved · result acknowledged' : 'Penguin · local sessions · clean shutdown')
} finally {
  clearTimeout(timeout)
  if (child.exitCode === null) child.kill()
  rmSync(home, { recursive: true, force: true })
}
