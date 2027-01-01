#!/bin/sh
set -eu
test "$(uname -m)" = arm64 || { echo 'Requires Apple Silicon' >&2; exit 1; }
npm run desktop
dir=src-tauri/target/release/bundle/macos
node smoke.mjs "$dir/Penguin.app/Contents/Resources/runtime" --chat
node smoke.mjs "$dir/Penguin.app/Contents/Resources/runtime" --workspace-test
cd "$dir"
archive=Penguin-macos-arm64.zip
ditto -c -k --sequesterRsrc --keepParent Penguin.app "$archive"
shasum -a 256 "$archive" > "$archive.sha256"
cat "$archive.sha256"
