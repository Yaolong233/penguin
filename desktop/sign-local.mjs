// Ad-hoc signing for this local macOS build only. Sign nested binaries first.
import { execFileSync } from 'node:child_process'
import { readdirSync } from 'node:fs'
import { join } from 'node:path'

const probe = process.argv.includes('--probe')
const app = 'src-tauri/target/release/bundle/macos/' + (probe ? 'Penguin Probe.app' : 'Penguin.app')
const runtime = join(app, 'Contents/Resources/runtime')
const nested = probe ? [] : readdirSync(join(runtime, 'vendor'), { recursive: true })
  .filter(file => file.endsWith('.so')).map(file => join(runtime, 'vendor', file))
for (const path of [...nested, join(runtime, 'lib/libpython3.11.dylib'), join(runtime, 'bin/python3.11'), app]) {
  execFileSync('codesign', ['--force', '--sign', '-', path], { stdio: 'inherit' })
}
execFileSync('codesign', ['--verify', '--deep', '--strict', app], { stdio: 'inherit' })
execFileSync(process.execPath, ['smoke.mjs', runtime, ...(probe ? ['--probe'] : [])], { stdio: 'inherit' })
