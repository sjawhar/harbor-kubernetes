"""Resolve the pod's GNU tools before changing directory, user, or environment."""

from typing import Final

RESOLVE_GNU_COREUTIL: Final = r"""
resolve_gnu_coreutil() {
    for name in "$1" "gnu$1"; do
        candidate=$(command -v "$name") || continue
        case "$candidate" in /*) ;; *) candidate="${PWD%/}/$candidate" ;; esac
        [ -f "$candidate" ] && [ -x "$candidate" ] || continue
        version=$(LC_ALL=C "$candidate" --version </dev/null 2>/dev/null) || continue
        first_line=${version%%'
'*}
        case "$1:$first_line" in
            *'(GNU coreutils)'*|'dd:dd (coreutils) '*)
                printf '%s\n' "$candidate"
                return
                ;;
        esac
    done
    return 1
}
"""

GNU_TIMEOUT_UNAVAILABLE: Final = 127
MISSING_GNU_TIMEOUT: Final = (
    "printf '%s\\n' 'Task image requires GNU coreutils (timeout)' >&2; "
    + f"exit {GNU_TIMEOUT_UNAVAILABLE}"
)
REQUIRE_GNU_TIMEOUT: Final = (
    RESOLVE_GNU_COREUTIL
    + f"gnu_timeout=$(resolve_gnu_coreutil timeout) || {{ {MISSING_GNU_TIMEOUT}; }}\n"
)
