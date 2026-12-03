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


def wait_through_timeout(script: str) -> str:
    """Keep GNU timeout waiting for live members of its group after TERM."""
    return (
        "received_term=\ntrap 'received_term=1' TERM\n"
        + script
        + r"""
status=$?
[ -n "$received_term" ] || exit "$status"

read_process_stat() {
    stat_line=
    # A process name may contain newlines; the fields we need are on the last line.
    while IFS= read -r line; do stat_line=$line; done 2>/dev/null < "$1"
    [ -n "$stat_line" ]
}
live_group_member() {
    local group="$1" session="$2" path pid
    for path in /proc/[0-9]*/stat; do
        pid=${path%/stat}
        pid=${pid##*/}
        [ "$pid" != "$$" ] && [ "$pid" != "$group" ] || continue
        read_process_stat "$path" || continue
        set -- ${stat_line##*) }
        case "$1" in Z|X) continue ;; esac
        [ "$3" = "$group" ] && [ "$4" = "$session" ] && return 0
    done
    return 1
}
if read_process_stat "/proc/$$/stat"; then
    set -- ${stat_line##*) }
    # GNU timeout is the group leader; neither it nor this wrapper is task work.
    while live_group_member "$3" "$4"; do sleep 0.05; done
fi
exit "$status"
"""
    )
