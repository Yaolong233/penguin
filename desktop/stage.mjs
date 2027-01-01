// Stage only the application modules and an explicitly selected relocatable CPython.
// Never copy the user's environment, package directory, database or config.
import { cpSync, mkdirSync, rmSync, existsSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { join, basename } from 'node:path'
import { fileURLToPath } from 'node:url'

process.chdir(fileURLToPath(new URL('.', import.meta.url)))
const root = process.env.PENGUIN_CPYTHON
if (!root || !existsSync(join(root, 'lib/libpython3.11.dylib')))
  throw Error('Set PENGUIN_CPYTHON to a relocatable macOS CPython 3.11 installation.')
const out = 'src-tauri/runtime'
rmSync(out, { recursive: true, force: true })
mkdirSync(out, { recursive: true })
const modules = `
  agent app_protocol app_server application approvals attachments budget channel_io
  command_tool compaction consolidation context_builder date_tools delegation diagnostics
  embeddings extensions extraction file_tools governance loop loop_guard memory memory_records
  preferences protection provider recall recovery reminders run_journal run_store runtime services session_runtime sharing skills storage
  run_commands run_manager tool_registry web_tools workflow workspace
`.trim().split(/\s+/)
for (const module of modules) cpSync(join('..', module+'.py'), join(out, module+'.py'))
const entry = process.argv.includes('--probe') ? 'probe.py' : 'launch.py'
cpSync(entry, join(out, entry))
for (const part of ['bin/python3.11', 'lib/libpython3.11.dylib', 'lib/python3.11'])
  cpSync(join(root, part), join(out, part), {
    recursive: true,
    filter: (p) => !['site-packages', '__pycache__'].includes(basename(p)),
  })
execFileSync(join(out, 'bin/python3.11'), ['-I', '-S', '-B', join(out, entry), '--help'])
