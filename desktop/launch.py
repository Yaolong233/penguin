"""Load only packaged modules under isolated CPython (-I -S -B)."""
import json
import os
from pathlib import Path
import sys

root = Path(__file__).resolve().parent
sys.path[:0] = [str(root), str(root / 'vendor')]


def start():
    import certifi
    from app_server import main
    profile = {}
    if '--online' in sys.argv:
        # Private bootstrap frame before JSON-RPC. Avoid buffering the next request.
        profile = json.loads(sys.stdin.buffer.raw.readline(16384))
        os.environ.update(ASSISTANT_MODEL=profile['model'], ASSISTANT_BASE_URL=profile['url'],
                          ASSISTANT_API_KEY=profile['key'], SSL_CERT_FILE=certifi.where())
    return main(desktop=True, workspace_tools=profile.get('workspace') is True)


if __name__ == '__main__':
    sys.exit(start())
