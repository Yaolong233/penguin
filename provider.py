"""Async Chat Completions transport. Only complete responses reach AgentLoop."""
import asyncio
from dataclasses import dataclass
import json
import math
import os
from urllib.parse import urlsplit
from urllib.request import getproxies, proxy_bypass


@dataclass(frozen=True)
class Timeouts:
    connect: float = 15
    first: float = 300
    progress: float = 120
    total: float | None = None

    def __post_init__(self):
        values = [self.connect, self.first, self.progress]
        if self.total is not None:
            values.append(self.total)
        if any(not math.isfinite(value) or value <= 0 for value in values):
            raise ValueError('模型超时时间必须是有限正数')


def _invalid_constant(value):
    raise ValueError('工具参数包含非 JSON 数字')


def validate_choice(choice):
    """Check the entire response envelope before dispatch. Tool schemas remain per-call."""
    if not isinstance(choice, dict) or not isinstance(choice.get('message'), dict):
        raise ValueError('模型响应缺少消息')
    msg = choice['message']
    calls = msg.get('tool_calls')
    if calls is None:
        calls = []
    if not isinstance(calls, list) or len(calls) > 5:
        raise ValueError('工具调用列表无效或超过上限')
    if choice.get('finish_reason') != ('tool_calls' if calls else 'stop'):
        raise ValueError('模型回复未正常结束，已停止。')
    content = msg.get('content')
    if content is not None and not isinstance(content, str):
        raise ValueError('模型消息正文无效')
    if not calls and not (content and content.strip()):
        raise ValueError('模型没有返回有效答案')
    seen = set()
    for call in calls:
        if not isinstance(call, dict) or call.get('type', 'function') != 'function':
            raise ValueError('不支持的工具调用类型')
        identifier = call.get('id')
        if not isinstance(identifier, str) or not identifier.strip() or identifier in seen:
            raise ValueError('工具调用 ID 无效或重复')
        seen.add(identifier)
        fn = call.get('function')
        if not isinstance(fn, dict) or not isinstance(fn.get('name'), str) or not fn['name'].strip():
            raise ValueError('工具名称无效')
        raw = fn.get('arguments')
        try:
            if not isinstance(raw, str) or not isinstance(json.loads(raw, parse_constant=_invalid_constant), dict):
                raise ValueError
        except (ValueError, RecursionError) as exc:
            raise ValueError('工具参数必须是完整的 JSON 对象，整批未执行。') from exc
    return choice


class Completion:
    def __init__(self):
        self.text = []
        self.reasoning = []
        self.calls = {}
        self.finish = None
        self.usage = None

    def add(self, packet):
        """Return true only when generation advances, never for usage or role."""
        if 'error' in packet:
            raise ValueError('模型服务在生成过程中返回错误')
        if packet.get('usage'):
            self.usage = packet['usage']
        choices = packet.get('choices')
        if not choices:
            return False
        choice, = choices
        delta = choice.get('delta') or {}
        if self.finish is not None:
            raise ValueError('模型结束标记后出现额外内容')
        self.finish = choice.get('finish_reason')
        content = delta.get('content')
        reasoning = delta.get('reasoning_content')
        if content:
            self.text.append(content)
        if reasoning:
            self.reasoning.append(reasoning)
        advanced = bool(content or reasoning)
        for part in delta.get('tool_calls') or []:
            index = part['index']
            if type(index) is not int or not 0 <= index < 5:
                raise ValueError('无效的工具调用序号')
            call = self.calls.setdefault(index, dict(id='', type='function',
                                                    function=dict(name='', arguments='')))
            if part.get('type') not in (None, 'function'):
                raise ValueError('不支持的工具调用类型')
            if part.get('id'):
                if call['id'] and call['id'] != part['id']:
                    raise ValueError('工具调用 ID 发生变化')
                call['id'] = part['id']
            function = part.get('function') or {}
            for field in ('name', 'arguments'):
                if function.get(field):
                    call['function'][field] += function[field]
                    advanced = True
        return advanced

    def result(self):
        if not self.finish:
            raise ValueError('模型响应缺少结束原因')
        message = dict(content=''.join(self.text) or None)
        if self.calls:
            if self.finish != 'tool_calls' or sorted(self.calls) != list(range(len(self.calls))):
                raise ValueError('模型工具调用未完整结束')
            message['tool_calls'] = [self.calls[i] for i in range(len(self.calls))]
            if self.reasoning:
                message['reasoning_content'] = ''.join(self.reasoning)
        return validate_choice(dict(message=message, finish_reason=self.finish, usage=self.usage))


async def events(lines):
    """SSE records end at blank lines. Ignore comments, including keep-alives."""
    data = []
    async for raw in lines:
        line = raw.decode('utf-8').rstrip('\r\n')
        if line.startswith('data:'):
            data.append(line[5:].lstrip(' '))
        elif not line and data:
            yield '\n'.join(data)
            data.clear()
    if data:
        yield '\n'.join(data)


async def read_progress(stream, completion):
    async for data in stream:
        if data == '[DONE]':
            return completion.result()
        if completion.add(json.loads(data)):
            return None
    raise ValueError('模型流中断，未收到 [DONE]')


def needs_quoted_history():
    host = urlsplit(os.getenv('ASSISTANT_BASE_URL', '')).hostname
    return host == 'api.deepseek.com' or 'deepseek' in os.getenv('ASSISTANT_MODEL', '').lower()


def model_proxy(host):
    # Respect system HTTPS routing without loading .netrc credentials.
    if not host or host in ('localhost', '127.0.0.1', '::1') or proxy_bypass(host):
        return None
    return getproxies().get('https')


def configuration(model=None):
    model = model or os.getenv('ASSISTANT_MODEL')
    key = os.getenv('ASSISTANT_API_KEY')
    base = os.getenv('ASSISTANT_BASE_URL', 'https://api.openai.com/v1').rstrip('/')
    url = urlsplit(base)
    local = url.hostname in {'localhost', '127.0.0.1', '::1'}
    if not model or (not local and not key):
        raise ValueError('未配置模型。可用 /files、/read、/history，或参考 README 配置。')
    if url.scheme != 'https' and not (local and url.scheme == 'http'):
        raise ValueError('远程端点必须使用 HTTPS')
    try:
        import aiohttp
    except ImportError as exc:
        raise RuntimeError('在线问答需要 aiohttp，请按 README 安装在线依赖。') from exc

    return model, key, base, url, aiohttp


async def chat(messages, *, tools, timeout, max_tokens, settings=Timeouts(), model=None, preview=None):  # noqa: ASYNC109 - Provider API accepts a per-call deadline.
    model, key, base, url, aiohttp = configuration(model)
    headers = {'Authorization': 'Bearer ' + key} if key else {}
    body = dict(model=model, messages=messages, max_tokens=max_tokens,
                stream=True, stream_options={'include_usage': True})
    if tools:
        body['tools'] = tools
    clock = asyncio.get_running_loop().time
    deadline = clock() + min(timeout, settings.total or math.inf)
    phase = '首次有效响应'
    phase_end = clock() + settings.first

    def remaining():
        return min(deadline, phase_end) - clock()

    # Bound connection separately. The first progress deadline also covers
    # uploading the prompt and waiting for HTTP headers.
    transport = aiohttp.ClientTimeout(total=None, connect=settings.connect, ceil_threshold=math.inf)
    try:
        async with aiohttp.ClientSession(timeout=transport) as session:
            response = await asyncio.wait_for(session.post(
                base + '/chat/completions', headers=headers, json=body, allow_redirects=False,
                proxy=model_proxy(url.hostname),
            ), remaining())
            async with response:
                if response.status != 200:
                    raise ValueError(f'模型请求失败，HTTP {response.status}')
                if response.content_type == 'application/json':
                    data = await asyncio.wait_for(response.json(), remaining())
                    if not isinstance(data, dict) or 'error' in data:
                        raise ValueError('模型服务返回错误')
                    choices = data.get('choices')
                    if not isinstance(choices, list) or len(choices) != 1:
                        raise ValueError('需要一份完整的模型回复')
                    return dict(validate_choice(choices[0]), usage=data.get('usage'))
                stream = events(response.content)
                completion = Completion()
                while True:
                    result = await asyncio.wait_for(read_progress(stream, completion), remaining())
                    if preview is not None and completion.text and not completion.calls:
                        preview(completion.text)
                    if result is not None:
                        return result
                    phase = '生成停滞'
                    phase_end = clock() + settings.progress
    except aiohttp.ConnectionTimeoutError as exc:
        raise TimeoutError('模型连接超时') from exc
    except asyncio.TimeoutError as exc:
        reason = '请求总时长' if deadline <= phase_end else phase
        raise TimeoutError(f'模型{reason}超时') from exc
    except aiohttp.ClientError as exc:
        raise OSError(f'模型连接异常（{type(exc).__name__}）') from exc
