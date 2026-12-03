"""Resolve the pod's GNU tools before changing directory, user, or environment."""

from typing import Final

RESOLVE_GNU_COREUTIL: Final = r"""
resolve_gnu_coreutil() {
    for name in "$1" "gnu$1"; do
        candidate=$(command -v "$name") || continue
        case "$candidate" in /*) ;; *) candidate="${PWD%/}/$candidate" ;; esac
        [ -f "$candidate" ] && [ -x "$candidate" ] || continue
        version=$(
            # Send the exit status on fd 3 before closing the pipe. The
            # reader prints the banner only after it has drained stdout.
            {
                {
                    LC_ALL=C "$candidate" --version </dev/null 2>/dev/null 3>&-
                    printf '%s\n' "$?" >&3
                } | {
                    IFS= read -r first_line || :
                    cat >/dev/null 2>/dev/null 3>&- ||
                        while IFS= read -r discard; do :; done
                    printf '%s\n' "$first_line"
                }
            } 3>&1
        ) || continue
        case "$version" in '0
'*) ;; *) continue ;; esac
        first_line=${version#*'
'}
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

REQUIRE_GNU_TIMEOUT: Final = (
    RESOLVE_GNU_COREUTIL
    + "unset gnu_timeout\n"
    + "gnu_timeout=$(resolve_gnu_coreutil timeout) || {\n"
    + "    printf '%s\\n' 'Task image requires GNU coreutils (timeout)' >&2\n"
    + "    exit 127\n"
    + "}\n"
)
