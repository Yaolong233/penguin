"""Optional local calendar arithmetic for Penguin."""

from datetime import date, timedelta

from loop_guard import ToolPolicy
from tool_registry import Tool


def shift_date(start, days):
    result = date.fromisoformat(start) + timedelta(days=days)
    weekday = '一二三四五六日'[result.weekday()]
    return f'{result.isoformat()} 星期{weekday}'


TOOLS = [
    Tool(
        'shift_date',
        '日期加减。start 为 YYYY-MM-DD，days 为自然日天数，可为负数，返回日期和星期。',
        shift_date,
        {'start': 'string', 'days': 'integer'},
        ('start', 'days'),
        policy=ToolPolicy(cancellable=True, safe_retry=True),
    ),
]
