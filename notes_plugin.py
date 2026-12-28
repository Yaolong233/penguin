"""Read selected UTF-8 notes and preserve source line numbers."""


def parse(data, max_chars):
    lines = []
    marker = '（已截断）'
    remaining = max_chars
    for number, line in enumerate(data.decode('utf-8-sig').splitlines(), 1):
        if not line.strip():
            continue
        part = f'L{number} {line}\n'
        if len(part) > remaining - len(marker):
            lines.append(part[: remaining - len(marker)] + marker)
            break
        lines.append(part)
        remaining -= len(part)
    return ''.join(lines).rstrip()
