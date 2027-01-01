"""Load only the packaged modules under isolated CPython (-I -S -B)."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from app_server import main

if __name__ == '__main__':
    sys.exit(main())
