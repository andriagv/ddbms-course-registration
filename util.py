"""Shared helpers: paths, console output and crash injection."""

import os
import signal
import sys
import threading
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

USE_COLOR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
COLORS = {
    "red": "31", "green": "32", "yellow": "33", "blue": "34",
    "magenta": "35", "cyan": "36", "grey": "90", "bold": "1",
}

_print_lock = threading.Lock()
_start = time.time()


def color(text, name):
    if not USE_COLOR:
        return text
    return f"\033[{COLORS[name]}m{text}\033[0m"


def log(source, message, tint=None):
    """Thread-safe event line: '[ 0.42s] Node_A       | message'."""
    elapsed = time.time() - _start
    line = f"[{elapsed:5.2f}s] {source:<12} | {message}"
    with _print_lock:
        print(color(line, tint) if tint else line, flush=True)


def header(title):
    bar = "=" * 72
    with _print_lock:
        print("\n" + color(bar, "bold"))
        print(color(f"  {title}", "bold"))
        print(color(bar, "bold"), flush=True)


def crash_point(name):
    """Kill the process immediately if CRASH_AT=<name> is set.

    SIGKILL cannot be caught, so nothing gets cleaned up: exactly like a
    power failure. Used by crash_test.py to stop at a precise moment.
    """
    if os.environ.get("CRASH_AT") == name:
        log("CRASH", f"*** process killed at crash point '{name}' ***", "red")
        sys.stdout.flush()
        os.kill(os.getpid(), signal.SIGKILL)


def pause_point(name):
    """Stop and wait if PAUSE_AT=<name> is set (manual Ctrl+C crash test)."""
    if os.environ.get("PAUSE_AT") == name:
        log("PAUSE", f"paused at '{name}' - press Ctrl+C NOW to crash the process",
            "yellow")
        time.sleep(120)
