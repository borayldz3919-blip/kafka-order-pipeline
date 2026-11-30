"""Tiny helpers for colourful, readable terminal output during the demo."""

import os
import sys
from datetime import datetime

# Enables ANSI colours in the classic Windows console.
if os.name == "nt":
    os.system("")

_COLOURS = {
    "grey": "\033[90m",
    "red": "\033[91m",
    "green": "\033[92m",
    "yellow": "\033[93m",
    "blue": "\033[94m",
    "magenta": "\033[95m",
    "cyan": "\033[96m",
    "bold": "\033[1m",
}
_RESET = "\033[0m"

# One colour per partition makes it easy to see "same key -> same partition".
_PARTITION_COLOURS = ["cyan", "magenta", "yellow", "green", "blue", "red"]


def colour(text, name):
    if not sys.stdout.isatty() and os.getenv("FORCE_COLOR") is None:
        return str(text)
    return f"{_COLOURS[name]}{text}{_RESET}"


def partition_tag(partition):
    name = _PARTITION_COLOURS[partition % len(_PARTITION_COLOURS)]
    return colour(f"[P{partition}]", name)


def log(service, message):
    now = datetime.now().strftime("%H:%M:%S")
    print(f"{colour(now, 'grey')} {colour(service, 'bold')} {message}", flush=True)
