"""The detached state checks under a concurrent rename of the launch permit."""

from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path

from harbor_kubernetes._detached_exec import (
    _PATH_ASSIGNMENTS,
    _PATHS,  # pyright: ignore[reportPrivateUsage]
    _STATE_ROOT,
)

# The lease renames the private permit into place after the directory test of
# private_dir fails and before its presence test runs. A loaded container can
# deschedule prepare between the two, so the interleaving is real.
_RENAME_LANDS_BETWEEN_CHECKS = r"""
present() {
    [ -e "$permit" ] || { mkdir -m 700 -- "$permit" && chmod g-s -- "$permit"; }
    [ -L "$1" ] || [ -e "$1" ]
}
until private_dir "$permit"; do :; done
echo waited
"""


def test_prepare_wait_accepts_a_permit_renamed_in_between_its_checks(
    tmp_path: Path,
) -> None:
    root = tmp_path / "root"
    runtime = root / "run"
    state = runtime / _STATE_ROOT.rsplit("/", 1)[1]
    for path, mode in ((root, 0o755), (runtime, 0o755), (state, 0o700)):
        path.mkdir()
        path.chmod(mode)
    assignments = (
        f"system_root={shlex.quote(str(root))}\n"
        + f"runtime_root={shlex.quote(str(runtime))}\n"
        + f"trusted_uid={os.geteuid()}\n"
    )
    script = _PATHS.replace(_PATH_ASSIGNMENTS, assignments, 1)
    directory = state / "harbor-exec-permit-race"

    done = subprocess.run(
        [
            "sh",
            "-c",
            script + _RENAME_LANDS_BETWEEN_CHECKS,
            "harbor-detach-prepare",
            str(directory),
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )

    # The permit is private and valid: prepare must wait on, not end as unsafe.
    assert (done.returncode, done.stdout, done.stderr) == (0, "waited\n", "")
