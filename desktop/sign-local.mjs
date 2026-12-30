// Ad-hoc signing for this local macOS probe only. Sign nested binaries first.
import { execFileSync } from 'node:child_process'
import { join } from 'node:path'

const app = 'src-tauri/target/release/bundle/macos/Penguin Probe.app'
const runtime = join(app, 'Contents/Resources/runtime')
for (const path of [join(runtime, 'lib/libpython3.11.dylib'), join(runtime, 'bin/python3.11'), app]) {
  execFileSync('codesign', ['--force', '--sign', '-', path], { stdio: 'inherit' })
}
execFileSync('codesign', ['--verify', '--deep', '--strict', app], { stdio: 'inherit' })
execFileSync(process.execPath, ['smoke.mjs', runtime], { stdio: 'inherit' })
