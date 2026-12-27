"""Break one rule at a time in a copy of the code and check that the tests notice.

python scripts/break_it.py            all of them, about 25 minutes
python scripts/break_it.py refute     only those with this word in the description
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parent.parent
TESTS = ["tests/test_rules.py", "tests/test_membership.py", "tests/test_simulation.py"]


class Break(NamedTuple):
    what: str
    file: str
    old: str
    new: str


BREAKS = [
    Break(
        "probe targets are picked at random instead of in rounds",
        "membership.py",
        "            self._rng.shuffle(self._round)\n",
        "            self._round = self._rng.sample(self._round, min(1, len(self._round)))\n",
    ),
    Break(
        "no helpers are asked before a suspicion",
        "membership.py",
        "min(self.settings.helpers, len(others))",
        "0",
    ),
    Break(
        "suspects are never declared dead",
        "membership.py",
        "return base * (1 + self._doubt)",
        "return base * 1_000_000",
    ),
    Break(
        "a node does not refute claims about itself",
        "membership.py",
        "if self._me.state is State.LEFT or not must_refute(claim, self._me):",
        "if True:",
    ),
    Break(
        "a refutation does not raise the incarnation",
        "membership.py",
        "incarnation=claim.incarnation + 1)",
        "incarnation=claim.incarnation)",
    ),
    Break(
        "a restarted node ignores its former life",
        "rules.py",
        "return claim.incarnation >= own.incarnation and claim != own",
        "return claim.incarnation == own.incarnation and claim != own",
    ),
    Break(
        "a worse state wins whatever the incarnation",
        "rules.py",
        "if new.incarnation != held.incarnation:",
        "if new.incarnation != held.incarnation and new.state == held.state:",
    ),
    Break(
        "lost members are never contacted again",
        "membership.py",
        "if m.record.state is State.DEAD]",
        "if False]",
    ),
    Break(
        "deaths heard in a full exchange are believed at once",
        "membership.py",
        'if cause == "sync" and claim.state is State.DEAD',
        "if False and claim.state is State.DEAD",
    ),
    Break(
        "the accused is not told first",
        "membership.py",
        "if receiver and receiver.record.state is not State.ALIVE:",
        "if False:",
    ),
    Break(
        "time spent frozen counts against others",
        "membership.py",
        "if late <= self.settings.probe_timeout:",
        "if True:",
    ),
    Break(
        "gone members are forgotten at once",
        "membership.py",
        "now - member.since >= self.settings.forget_after:",
        "now - member.since >= 0:",
    ),
    Break(
        "repeated news restarts the clock",
        "rules.py",
        "        return new.state > held.state\n    return new.address",
        "        return new.state > held.state\n"
        "    return new.state is State.SUSPECT or new.address",
    ),
]


def tests_that_fail(change: Break) -> list[str]:
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        ignore = shutil.ignore_patterns("__pycache__")
        shutil.copytree(ROOT / "gossipmesh", copy / "gossipmesh", ignore=ignore)
        shutil.copytree(ROOT / "tests", copy / "tests", ignore=ignore)
        shutil.copy(ROOT / "pyproject.toml", copy)
        target = copy / "gossipmesh" / change.file
        source = target.read_text(encoding="utf-8")
        if source.count(change.old) != 1:
            raise SystemExit(f"cannot apply: {change.what}")
        target.write_text(source.replace(change.old, change.new), encoding="utf-8")
        environment = os.environ | {"PYTHONPATH": folder, "PYTHONDONTWRITEBYTECODE": "1"}
        where = "import gossipmesh; print(gossipmesh.__file__)"
        loaded = subprocess.run(
            [sys.executable, "-c", where], cwd=copy, env=environment, capture_output=True, text=True
        ).stdout.strip()
        if copy.resolve() not in Path(loaded).resolve().parents:
            raise SystemExit(f"the tests would use {loaded}, not the changed copy")
        command = [sys.executable, "-m", "pytest", "-q", "--tb=no", "-p", "no:cacheprovider"]
        output = subprocess.run(
            [*command, *TESTS], cwd=copy, env=environment, capture_output=True, text=True
        ).stdout
    return re.findall(r"^(?:FAILED|ERROR) tests/(\S+)", output, re.MULTILINE)


def main() -> int:
    wanted = " ".join(sys.argv[1:])
    missed = 0
    for change in BREAKS:
        if wanted not in change.what:
            continue
        failed = tests_that_fail(change)
        direct = [name for name in failed if "test_simulation" not in name]
        clusters = len(failed) - len(direct)
        missed += not failed
        verdict = "caught" if failed else "MISSED"
        print(f"{verdict}: {change.what}: {len(direct)} direct, {clusters} cluster", flush=True)
        for name in failed:
            print(f"    {name}", flush=True)
    return 1 if missed else 0


if __name__ == "__main__":
    sys.exit(main())
