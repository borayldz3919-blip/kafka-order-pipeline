"""
Control flags as small files in data/control/.

The web dashboard uses them to ask a running service to stop cleanly
or to crash on purpose. Works the same on Windows, macOS and Linux.
"""

import os

from common.config import PAYMENTS_DB

CONTROL_DIR = os.path.join(os.path.dirname(PAYMENTS_DB), "control")


def _path(name, kind):
    return os.path.join(CONTROL_DIR, f"{name}.{kind}")


def raise_flag(name, kind):
    os.makedirs(CONTROL_DIR, exist_ok=True)
    open(_path(name, kind), "w").close()


def take_flag(name, kind):
    """Return True (and remove the flag) if it was raised."""
    path = _path(name, kind)
    if os.path.exists(path):
        try:
            os.remove(path)
        except OSError:
            pass
        return True
    return False


def clear_flags(name):
    for kind in ("stop", "crash"):
        take_flag(name, kind)
