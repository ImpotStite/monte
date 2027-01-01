#!/usr/bin/env bash
# Keeps Rust builds from filling the disk that holds the repo. Before a cargo
# command, it deletes superseded builds if space is low, and refuses the
# command only if that does not free enough: a clean debug build adds several
# GB at once, so a warning after the fact comes too late.
#
#   disk-guard.sh pre    PreToolUse on Bash: before a cargo build, prune below
#                        WARN_GB, then deny below BLOCK_GB
#   disk-guard.sh warn   PostToolUse / UserPromptSubmit: add a warning below WARN_GB
#
# Claude Code runs this from .claude/settings.json, and Codex runs `pre` from
# .codex/hooks.json once the user trusts that hook. AGENTS.md covers agents that
# run neither.
#
# A command containing DISK_GUARD_OK=1 is let through, for when space
# cannot be freed and the build is still worth trying.
set -u

mode="${1:-warn}"
event="${2:-PostToolUse}"
block_gb="${DISK_GUARD_BLOCK_GB:-15}"
warn_gb="${DISK_GUARD_WARN_GB:-25}"
# Only Claude Code sets CLAUDE_PROJECT_DIR.
root="${CLAUDE_PROJECT_DIR:-$(git rev-parse --show-toplevel 2>/dev/null || pwd)}"

input="$(cat)"

free_gb() {
  df -Pk "$root" 2>/dev/null | awk 'NR == 2 { print int($4 / 1024 / 1024) }'
}
avail_gb="$(free_gb)"
[ -n "$avail_gb" ] || exit 0

# Delete workspace builds of older versions, and all but the $1 newest copies of
# the rest, in every profile. It does nothing while another cargo command runs.
prune() {
  python3 "$root/scripts/prune_target.py" --keep "$1" >/dev/null 2>&1 || true
  avail_gb="$(free_gb)"
}

# Sizes of the parts of target/ that can be deleted at the cost of a full
# rebuild, to say what freeing space would buy.
reclaimable() {
  local out="" path size
  for path in target/release target/perf target/debug; do
    if [ -d "$root/$path" ]; then
      size="$(du -sh "$root/$path" 2>/dev/null | cut -f1)"
      out="$out $path=$size"
    fi
  done
  echo "${out# }"
}

json_string() {
  # Escape for a JSON string value (backslashes, quotes, newlines).
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' | awk '{ printf "%s\\n", $0 }' | sed 's/\\n$//'
}

case "$mode" in
  pre)
    # Match only tool_input.command, not the description or other payload
    # fields. The pattern is a JSON string, escaped quotes included; no other
    # field of a Bash PreToolUse payload is named "command".
    cmd="$(printf '%s' "$input" | grep -oE '"command"[[:space:]]*:[[:space:]]*"([^"\\]|\\.)*"' | head -n1)"
    printf '%s' "$cmd" | grep -Eq '(^|[^[:alnum:]_-])cargo[[:space:]]+(\+[[:alnum:].-]+[[:space:]]+)?(build|b|test|t|run|r|check|c|clippy|bench|doc|install|nextest)([^[:alnum:]_-]|$)' || exit 0
    printf '%s' "$cmd" | grep -q 'DISK_GUARD_OK=1' && exit 0
    [ "$avail_gb" -lt "$warn_gb" ] && prune 2
    # Last resort: this can delete a build still in use, which costs a rebuild
    # of the workspace, but not of its dependencies.
    [ "$avail_gb" -lt "$block_gb" ] && prune 1
    [ "$avail_gb" -lt "$block_gb" ] || exit 0
    reason="Disk guard: only ${avail_gb} GB free on the repo's disk (threshold ${block_gb} GB). A Rust build can add several GB at once and fill it. Superseded builds were already deleted, unless another cargo command is running; if one is, wait for it and retry. Otherwise free space first: $(reclaimable). Prefer deleting target/release or target/perf if not needed. Deleting target/debug forces a full rebuild. If space cannot be freed and the build must run anyway, prefix the command with DISK_GUARD_OK=1."
    printf '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"%s"}}\n' "$(json_string "$reason")"
    ;;
  warn)
    [ "$avail_gb" -lt "$warn_gb" ] || exit 0
    msg="Disk guard: only ${avail_gb} GB free on the repo's disk. The next cargo command deletes superseded builds automatically, so there is no need to delete anything in target/debug; removing target/debug/incremental only makes builds slower."
    printf '{"hookSpecificOutput":{"hookEventName":"%s","additionalContext":"%s"}}\n' "$event" "$(json_string "$msg")"
    ;;
esac
exit 0
