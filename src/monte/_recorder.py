"""How to run a recorder: one program, `recorder`, takes the venue as its argument.

Service configs, NATS logins, and funding registrations name a recorder
`<venue>_recorder`, such as `kraken_futures_recorder`.
"""

from __future__ import annotations

from pathlib import Path
import re

RECORDER_PROGRAM = "recorder"
RECORDER_SOURCE = Path("crates/market_data_recorder/src/bin/recorder.rs")


def recorder_command(name: str) -> list[str]:
    """The program and arguments that run `<venue>_recorder`."""
    return [RECORDER_PROGRAM, name.removesuffix("_recorder")]


def recorder_names(repo_root: Path) -> dict[str, str]:
    """Each recorder the checkout can run, and the runtime it runs on."""
    text = (repo_root / RECORDER_SOURCE).read_text(encoding="utf-8")
    names = {}
    for runtime, venues in re.findall(r"(?m)^    (feed_thread|multi_thread) \{\n(.*?)^    \}", text, re.DOTALL):
        for venue in re.findall(r'"(\w+)" =>', venues):
            names[f"{venue}_recorder"] = runtime
    return names
