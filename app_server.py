"""Compatibility entry point for existing stdio clients."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / 'src'))
from src.app_server import main, serve

if __name__ == '__main__':
    sys.exit(main())
