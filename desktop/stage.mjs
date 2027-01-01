// Stage only the application modules and an explicitly selected relocatable CPython.
// Never copy the user's environment, package directory, database or config.
import { cpSync, readFileSync, writeFileSync, mkdirSync, rmSync, existsSync, realpathSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { join, dirname, basename } from 'node:path'
import { notices } from './notices.mjs'
import { fileURLToPath } from 'node:url'

process.chdir(fileURLToPath(new URL('.', import.meta.url)))
const root = process.env.PENGUIN_CPYTHON || dirname(dirname(realpathSync(
  execFileSync('uv', ['python', 'find', '--managed-python', '3.11'], {encoding:'utf8'}).trim()
)))
if (!root || !existsSync(join(root, 'lib/libpython3.11.dylib')))
  throw Error('Set PENGUIN_CPYTHON to a relocatable macOS CPython 3.11 installation.')
const out = 'src-tauri/runtime'
rmSync(out, { recursive: true, force: true })
mkdirSync(out, { recursive: true })
const modules = `
  agent app_protocol app_server application approvals attachments budget channel_io
  command_tool compaction consolidation context_builder delegation diagnostics
  embeddings extensions extraction file_tools governance loop loop_guard memory memory_records
  preferences protection provider recall recovery reminders run_journal run_store runtime services session_runtime sharing skills storage
  run_commands run_manager tool_registry web_tools workflow workspace
`.trim().split(/\s+/)
for (const module of modules) cpSync(join('..', 'src', module+'.py'), join(out, module+'.py'))
const entry = process.argv.includes('--probe') ? 'probe.py' : 'launch.py'
cpSync(entry, join(out, entry))
if (entry === 'launch.py') {
  notices(out)
  execFileSync('uv', ['pip', 'install', '--python', join(root, 'bin/python3.11'),
    '--target', join(out, 'vendor'), '--only-binary', ':all:', '--require-hashes',
    '-r', 'requirements.txt'], { stdio: 'inherit' })
  // Console entry points contain the builder's interpreter path and are never used.
  rmSync(join(out, 'vendor/bin'), { recursive: true, force: true })
  rmSync(join(out, 'vendor/.lock'), { force: true })
}
for (const part of ['bin/python3.11', 'lib/libpython3.11.dylib', 'lib/python3.11'])
  cpSync(join(root, part), join(out, part), {
    recursive: true,
    filter: (p) => !['site-packages', '__pycache__'].includes(basename(p)),
  })
// uv embeds its installation prefix in the library ID and build metadata.
const lib = 'libpython3.11.dylib'
execFileSync('install_name_tool', ['-id', '@rpath/'+lib, join(out, 'lib', lib)])
execFileSync('codesign', ['--force', '--sign', '-', join(out, 'lib', lib)])
const metadata = join(out, 'lib/python3.11/_sysconfigdata__darwin_darwin.py')
if (existsSync(metadata)) {
  const data = readFileSync(metadata, 'utf8').replaceAll(realpathSync(root), '/usr/local')
  writeFileSync(metadata, data)
}
execFileSync(join(out, 'bin/python3.11'), ['-I', '-S', '-B', join(out, entry), '--help'])
