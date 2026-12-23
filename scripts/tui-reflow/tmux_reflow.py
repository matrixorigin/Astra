"""Exercise native tmux reflow and scrollback on a private server."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


def journey(root):
    def tmux(*args):
        return subprocess.check_output(
            ["tmux", "-S", str(root / "socket"), "-f", "/dev/null", *args],
            text=True, timeout=5,
        )

    def wait_for(text):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            screen = tmux("capture-pane", "-p")
            if text in screen:
                return
            time.sleep(0.05)
        raise AssertionError(f"Missing {text!r} on screen:\n{screen}")

    binary = Path(os.environ.get("ASTRA_TEST_BINARY", "../../target/debug/astra")).resolve()
    bridge = Path(__file__).with_name("pty_bridge.py").resolve()
    tmux("new-session", "-d", "-x", "100", "-y", "30",
         sys.executable, str(bridge), str(binary), str(root), "0", "--tmux")
    try:
        wait_for("Trust this workspace")
        tmux("send-keys", "Enter")
        wait_for("Message Astra")
        tmux("send-keys", "-l", "DRAFT_SENTINEL")
        for cols in (100, 50, 120, 45, 130, 40, 100, 60, 140, 100):
            tmux("resize-window", "-x", str(cols))
            wait_for("╭" + "─" * (cols - 2) + "╮")
            wait_for("DRAFT_SENTINEL")
            history = tmux("capture-pane", "-p", "-S", "-", "-J")
            for marker in ("RESIZE_HISTORY_SENTINEL", "A S T R A", "Workspace trusted",
                           "DRAFT_SENTINEL", "╭", "╰", "resize-model"):
                assert history.count(marker) == 1, f"{cols} cols: {marker!r}\n{history}"
        tmux("send-keys", "C-u")
        tmux("set-buffer", "/explain")
        tmux("paste-buffer", "-p")
        tmux("send-keys", "Enter")
        wait_for("Explain on")
        wait_for("Message Astra")
        history = tmux("capture-pane", "-p", "-S", "-", "-J")
        assert "DRAFT_SENTINEL" not in history and history.count("Explain on") == 1, history
        rows = history.splitlines()
        result = next(i for i, row in enumerate(rows) if "Explain on" in row)
        composer = next(i for i, row in enumerate(rows) if row.startswith("╭"))
        assert 0 < composer - result <= 3, history
        print("PASS tmux native scrollback, repeated width changes and draft submission")
    finally:
        tmux("kill-server")


if shutil.which("tmux"):
    with tempfile.TemporaryDirectory(prefix="astra-tmux-") as root:
        journey(Path(root))
else:
    print("SKIP tmux is unavailable")
