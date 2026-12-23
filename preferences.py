"""Match whole first-person preference statements to a closed set of values."""

import re
import unicodedata

TOPICS = {
    '回答语言': ('语言', '回复语言', '输出语言'),
    '回答详略': ('详略', '回答长度', '回复长度', '详细程度'),
    '回答顺序': ('顺序', '组织方式'),
    '回答格式': ('格式', '输出格式', '回复格式'),
}
# A broad manual style preference takes precedence over all formatting choices.
STYLE = {'回答方式', '回答风格', '回复方式', '回复风格', '输出', '风格'}
INTRO = r'(?:(?:(?:以后|今后|平时),?)?我(?:更|一直|通常)?(?:喜欢|希望|偏好|习惯)|(?:以后|今后),?请?)'
REPLY = r'(?:回答|回复|答复|作答)'
RULES = (
    (
        '回答详略',
        '简洁回答',
        rf'(?:简洁|简短|精简|简明|简练)(?:一点|一些)?的?{REPLY}|{REPLY}(?:尽量)?(?:简洁|简短|精简|简明|简练)(?:一点|一些)?',
    ),
    (
        '回答详略',
        '详细回答',
        rf'(?:详细|详尽|细致)(?:一点|一些)?的?{REPLY}|{REPLY}(?:尽量)?(?:详细|详尽|细致)(?:一点|一些)?',
    ),
    ('回答顺序', '先给结论，再解释原因', r'先(?:给出|给|说|讲)结论[, ]*再(?:解释|分析|说|讲)(?:原因|理由)?'),
    ('回答顺序', '先给结论', r'先(?:给出|给|说|讲)结论|结论先行'),
    ('回答格式', '分点回答', rf'(?:用)?(?:分点|分条|列表)(?:的方式)?{REPLY}'),
    ('回答格式', '用表格回答', rf'(?:使用|用)?表格(?:的形式)?{REPLY}'),
    ('回答格式', '用 Markdown 回答', rf'(?:使用|用)?markdown(?:格式)?{REPLY}'),
)
LANGUAGES = {
    '中文': '中文',
    '汉语': '中文',
    '英文': '英文',
    '英语': '英文',
    '简体中文': '简体中文',
    '繁体中文': '繁体中文',
    '日语': '日语',
}


def extract(text):
    if len(text) > 100 or not text.isprintable():
        return None
    text = unicodedata.normalize('NFKC', text).casefold().replace(' ', '').rstrip('。.!')
    match = re.fullmatch(INTRO + r'(?:你)?(?:以后|今后)?(?:都|总是|默认)?(?:能)?(.+)', text)
    if not match:
        return None
    body = match[1]
    language = re.fullmatch(rf'(?:使用|用)?({"|".join(LANGUAGES)}){REPLY}(?:我|问题)?', body)
    if language:
        return '回答语言', f'用{LANGUAGES[language[1]]}回答'
    for topic, value, pattern in RULES:
        if re.fullmatch(pattern, body):
            return topic, value
    return None


def covered(topic, value):
    """Map explicit preferences, including older free-form records, to protected topics."""
    topics = {key for key, aliases in TOPICS.items() if topic == key or topic in aliases}
    pair = extract(value) or extract('我喜欢' + value)
    if pair:
        topics.add(pair[0])
    return set(TOPICS) if not topics and topic in STYLE else topics
