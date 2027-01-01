import { execFileSync } from 'node:child_process'
import { readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'

// Include dependency notices with the binary, without shipping build paths or the cargo cache.
export function notices(out) {
  const manifest = 'src-tauri/Cargo.toml'
  const host = execFileSync('rustc', ['-vV'], {encoding:'utf8'}).match(/^host: (.+)$/m)[1]
  const { packages } = JSON.parse(execFileSync('cargo', [
    'metadata', '--manifest-path', manifest, '--format-version', '1', '--locked', '--filter-platform', host,
  ], {encoding:'utf8', maxBuffer:32*1024*1024}))
  const sections = [readFileSync('dist/frontend-licenses.md','utf8'), '# Rust dependencies']
  for (const pkg of packages.filter(p=>p.source)) {
    sections.push('## '+pkg.name+' '+pkg.version+' · '+(pkg.license || 'See license file'))
    const root = dirname(pkg.manifest_path)
    for (const file of readdirSync(root, {withFileTypes:true})) {
      if (file.isFile() && /^(COPYING|LICEN[CS]E|NOTICE)([._-]|$)/i.test(file.name)) {
        sections.push(readFileSync(join(root,file.name),'utf8'))
      }
    }
  }
  writeFileSync(join(out,'ThirdPartyNotices.md'), sections.join('\n\n'))
}
