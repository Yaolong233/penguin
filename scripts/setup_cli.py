"""Interactive CLI bootstrap. Only non-secret settings persist between launches."""
import getpass
import json
import os
from pathlib import Path
import sys
import tempfile
from urllib.parse import urlsplit
import warnings

ROOT = Path(__file__).resolve().parents[1]
CONFIG = Path.home() / '.config' / 'penguin' / 'cli.json'
WORKSPACE = Path.home() / 'Penguin Workspace'
PRESETS = {'1': 'http://localhost:11434/v1', '2': 'https://api.deepseek.com',
           '3': 'https://api.openai.com/v1'}


def validate(url, model):
    if not isinstance(url, str) or not isinstance(model, str) or not model.strip():
        raise ValueError
    if any(c.isspace() or not c.isprintable() for c in url + model) or '\\' in url:
        raise ValueError
    parsed = urlsplit(url)
    local = parsed.hostname in ('localhost', '127.0.0.1', '::1')
    if (not parsed.hostname or parsed.port == 0 or parsed.username is not None
            or '?' in url or '#' in url or url.endswith('/chat/completions')
            or parsed.scheme not in (('http', 'https') if local else ('https',))):
        raise ValueError
    return local


def configure():
    print('1  本机 Ollama    2  DeepSeek    3  OpenAI    4  自定义兼容接口')
    while True:
        choice = input('模型服务 [1-4]：').strip()
        if choice == '4':
            url = input('基础地址（不含 /chat/completions、密钥或参数）：').strip().rstrip('/')
        elif choice in PRESETS:
            url = PRESETS[choice]
        else:
            continue
        if choice == '1':
            print('请先启动 Ollama，用 ollama list 查看已安装的模型。')
        model = input('模型名（需支持工具调用）：').strip()
        try:
            validate(url, model)
        except ValueError:
            print('模型名或地址无效。远程服务必须使用 HTTPS，且不能包含账号或查询参数。')
            continue
        return url, model


def previous():
    try:
        data = json.loads(CONFIG.read_text(encoding='utf-8'))
        validate(data['url'], data['model'])
        return data['url'], data['model']
    except FileNotFoundError:
        return None
    except (ValueError, TypeError, KeyError):
        print('原配置无法读取，请重新配置。')
        return None


def save(url, model):
    CONFIG.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile('w', dir=CONFIG.parent, delete=False) as f:
        json.dump(dict(url=url, model=model), f)
    os.replace(f.name, CONFIG)


def main():
    profile = previous() if sys.argv[1] == 'cli' else None
    url, model = profile or configure()
    local = validate(url, model)
    print(f'模型 {model} · {url} · 切换请运行 ./start.sh setup')
    os.environ.pop('ASSISTANT_API_KEY', None)
    if not local:
        print('请核对上方地址。对话、记忆和工具结果可能发送到此服务。')
        if not sys.stdin.isatty():
            sys.exit('请在交互式终端中输入密钥。')
        with warnings.catch_warnings():
            warnings.simplefilter('error', getpass.GetPassWarning)
            key = getpass.getpass('API Key（隐藏输入，仅本次使用）：').strip()
        if not key:
            sys.exit('未输入 API Key，已取消。')
        os.environ['ASSISTANT_API_KEY'] = key
    if not profile:
        save(url, model)
    WORKSPACE.mkdir(parents=True, exist_ok=True)
    os.environ.update(ASSISTANT_BASE_URL=url, ASSISTANT_MODEL=model)
    print('输入问题开始对话，/quit 退出。', flush=True)
    os.execv(sys.executable, [sys.executable, str(ROOT / 'penguin'), '--online',
                              '--workspace', str(WORKSPACE)])


if __name__ == '__main__':
    try:
        main()
    except (EOFError, KeyboardInterrupt, getpass.GetPassWarning):
        sys.exit('已取消配置。')
    except OSError as error:
        sys.exit(f'启动失败，请检查目录权限和磁盘空间。{error}')
