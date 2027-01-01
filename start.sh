#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")"
unset ASSISTANT_API_KEY

desktop() {
    if [ "$(uname -s)" != Darwin ] || { [ "$(uname -m)" != arm64 ] && [ "$(sysctl -n hw.optional.arm64 2>/dev/null || true)" != 1 ]; }; then
        echo '桌面预览版需要 Apple Silicon Mac。请运行 ./start.sh cli 或 ./start.sh demo。' >&2
        exit 1
    fi
    version=0.1.0
    digest=55c136d66415909473e1632f03c8eba0a7de08977ecd804d39c3b1ee6abdc324
    url="https://github.com/Yaolong233/penguin/releases/download/desktop-v$version/Penguin-macos-arm64.zip"
    dest="$HOME/Applications/Penguin Desktop $version"
    app="$dest/Penguin.app"
    if [ ! -e "$app" ]; then
        mkdir -p "$dest"
        tmp=$(mktemp -d "$dest/.install.XXXXXXXX")
        trap 'rm -rf "$tmp"' EXIT
        echo "正在下载 Penguin Desktop ${version}（约 18 MB）并校验 SHA-256…"
        curl -q --proto '=https' --proto-redir '=https' -fSL --retry 2 --connect-timeout 15 --max-time 240 "$url" -o "$tmp/app.zip" ||
            { echo "下载失败。请检查网络，或手动下载 $url" >&2; exit 1; }
        (cd "$tmp" && printf '%s  app.zip\n' "$digest" | shasum -a 256 -c -) ||
            { echo '安装包校验失败，已停止。' >&2; exit 1; }
        ditto -x -k "$tmp/app.zip" "$tmp"
        codesign --verify --deep --strict "$tmp/Penguin.app"
        mv -n "$tmp/Penguin.app" "$dest/"
    fi
    codesign --verify --deep --strict "$app" ||
        { echo "应用校验失败，请先将 $app 移走后重试。" >&2; exit 1; }
    echo "打开 ${app}。首次使用请点击「配置模型」，测试连接后应用配置。"
    open "$app"
}

if [ "$#" -gt 1 ]; then echo '用法：./start.sh [desktop|cli|setup|demo]' >&2; exit 2; fi
mode=${1:-}
if [ -z "$mode" ]; then
    echo '🐧 Penguin'
    echo '1  macOS 桌面版 · M 系列 · 下载临时签名、未经公证的预览版'
    echo '2  命令行 · 自动安装依赖并配置模型'
    echo '3  离线演示 · 无需 API Key'
    printf '请选择 [1/2/3]：'
    read -r mode
fi
case "$mode" in
    1|desktop) desktop; exit ;;
    2|cli) mode=cli ;;
    3|demo) mode=demo ;;
    setup) ;;
    -h|--help) echo '用法：./start.sh [desktop|cli|setup|demo]'; exit ;;
    *) echo '请选择 desktop、cli、setup 或 demo。' >&2; exit 2 ;;
esac

python=python3
if ! python3 -c 'import sys; sys.exit(sys.version_info < (3,10))' 2>/dev/null; then
    command -v uv >/dev/null || { echo '请先安装 Python 3.10+ 或 uv，再重新运行。' >&2; exit 1; }
    uv python install 3.11
    python=$(uv python find --managed-python 3.11)
fi
if [ "$mode" = demo ]; then exec "$python" penguin --demo; fi

envdir=.venv-penguin
if [ ! -x "$envdir/bin/python" ]; then
    echo '正在创建 Penguin 专用 Python 环境…'
    if command -v uv >/dev/null; then
        uv venv --python "$python" "$envdir"
    else
        "$python" -m venv "$envdir" || { echo '请确认 Python 已安装 venv 和 pip 组件。' >&2; exit 1; }
    fi
fi
python="$envdir/bin/python"
if ! "$python" -c 'import aiohttp; assert (3,11) <= tuple(map(int, aiohttp.__version__.split(".")[:2])) < (4,0)' 2>/dev/null; then
    echo '正在安装模型连接依赖…'
    if command -v uv >/dev/null; then
        uv pip install --python "$python" 'aiohttp>=3.11,<4'
    else
        "$python" -m pip install 'aiohttp>=3.11,<4'
    fi
fi
exec "$python" scripts/setup_cli.py "$mode"
