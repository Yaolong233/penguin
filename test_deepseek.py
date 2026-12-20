"""Explicit live check only. Unit tests run the same scenario against local SSE."""
import asyncio
from contextlib import closing
from getpass import getpass, GetPassWarning
import warnings
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from agent import AgentRequest, CLI, SessionManager
from assistant import Workspace, make_agent
from budget import ContextBudget, Limits, estimate_tokens
from compaction import load_checkpoint
from provider import chat


async def scenario(report=print):
    with TemporaryDirectory() as directory:
        root = Path(directory)
        (root / 'ticket.txt').write_text('复核码 F-8352', encoding='utf-8')
        workspace = Workspace(root)
        sessions = SessionManager(':memory:', workspace)
        with closing(sessions.db):
            await check(workspace, sessions, report)


async def check(workspace, sessions, report):
    sessions.resolve(CLI)
    sessions.save(CLI, 'main', '青松计划暂定周三交付。请核对原始凭证编号。',
                  '原始凭证编号是 Q-7194。', delivered=True)
    sessions.save(CLI, 'main', '更正，交付日改为周五。始终遵守「禁止外发」。',
                  '已确认周五交付，禁止外发。', delivered=True)
    for i in range(10):
        sessions.save(CLI, 'main', f'青松计划的练习记录 {i}',
                      '本轮仅检查排版，交付安排无变化。' * 50, delivered=True)
    agent = make_agent(sessions, workspace, context=ContextBudget(10000),
                       limits=Limits(iterations=5, tools=4, seconds=180, tokens=60000),
                       config_dir=workspace.root / 'empty', trace=lambda _: None)
    results = []
    samples = []

    async def measured(messages, **options):
        body = dict(messages=messages)
        if options['tools']:
            body['tools'] = options['tools']
        estimate = estimate_tokens(body)
        if options['tools'] and not any(m['role'] == 'tool' for m in messages):
            if 'Q-7194' in str(messages):
                report('检索前已有编号，本轮仅验证检索路径。')
        choice = await chat(messages, **options)
        actual = (choice.get('usage') or {}).get('prompt_tokens')
        samples.append(actual)
        error = f'{(estimate / actual - 1):+.1%}' if actual else '未知'
        report(f'请求 {len(samples)}  输入估算 {estimate}  服务端 {actual}  原始偏差 {error}')
        return choice

    agent.loop.model = agent.loop.summary_model = measured
    request = AgentRequest('复核青松计划。先用 recall_history 的 search 搜索“原始凭证”，'
                           '再用 expand 展开命中的轮次核对原文，最后读取 ticket.txt。'
                           '即使摘要已有答案也要执行这三步。只返回凭证编号、复核码、最新交付日及外发限制，日期和限制沿用原话。', CLI)
    response = await agent.process(request)
    if response.stop_reason != 'completed':
        raise AssertionError(response.content)
    last, summary = load_checkpoint(sessions.db, sessions.scope(CLI), 'main')
    report(f'归档至第 {last} 轮，摘要 {summary}')
    report(f'回答 {response.content}')
    for message in sessions.recent(CLI, full=True):
        if message['role'] == 'tool':
            results.append(message['content'])
    checks = {
        '更正已归档': last >= 2,
        '摘要保留最新日期': '周五' in str(summary) and '周三' not in str(summary),
        '约束原话保留': '禁止外发' in str(summary.get('constraints')),
        '检索命中': any(' | ' in r and '原始凭证' in r for r in results),
        '展开原文': any('"question"' in r and 'Q-7194' in r for r in results),
        '读取文件': any('F-8352' in r for r in results),
        '回答核对': all(x in response.content for x in ('Q-7194', 'F-8352', '周五', '禁止外发'))
                    and '周三' not in response.content,
        '输入用量完整': all(samples) and len(samples) == response.usage.model_calls,
    }
    failed = [name for name, ok in checks.items() if not ok]
    if failed:
        raise AssertionError('未通过 ' + '、'.join(failed))
    report('全部检查通过')


if __name__ == '__main__':
    with warnings.catch_warnings():
        warnings.simplefilter('error', GetPassWarning)
        key = os.getenv('DEEPSEEK_API_KEY') or getpass('DeepSeek API Key（隐藏输入）: ')
    if not key.strip():
        raise SystemExit('缺少密钥，未发送请求。')
    with patch.dict(os.environ, ASSISTANT_BASE_URL='https://api.deepseek.com',
                    ASSISTANT_MODEL='deepseek-flash', ASSISTANT_API_KEY=key.strip()):
        asyncio.run(scenario())
