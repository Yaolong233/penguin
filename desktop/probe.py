"""Deterministic local model for the desktop transport probe. No provider credentials."""
import asyncio
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from app_server import main


async def probe_model(messages, **kwargs):
    await asyncio.sleep(1)
    if messages[-1]['role'] != 'tool':
        call = dict(id='sample', type='function', function=dict(
            name='read_file', arguments=json.dumps({'path': 'sample.md'})))
        return dict(finish_reason='tool_calls', message=dict(content=None, tool_calls=[call]))
    text = messages[-1]['content']
    result = '已读取样例文件，校验值为 PENGUIN-42。' if 'PENGUIN-42' in text else '未取得样例文件的校验值。'
    return dict(finish_reason='stop', message=dict(content=result))


if __name__ == '__main__':
    sys.exit(main(model_factory=lambda _: probe_model))
