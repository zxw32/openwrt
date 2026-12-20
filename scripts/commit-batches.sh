#!/usr/bin/env bash
# Commit + push working-tree changes in batches under GitHub's 2 GiB
# single-push limit. First fill is ~6.4 GB, so one push would be rejected
# ("pack exceeds maximum allowed size"); batches of <=1.2 GB are safe.
set -euo pipefail

MAX_BATCH=$((1200 * 1024 * 1024))
git config user.name "openwrt-sync[bot]"
git config user.email "openwrt-sync@users.noreply.github.com"

# All changed/untracked/deleted paths, NUL-separated.
mapfile -d '' -t paths < <(
  { git diff --name-only -z; git ls-files --others --exclude-standard -z; } | grep -zv '\.part$' | sort -zu
)
if [ "${#paths[@]}" -eq 0 ]; then
  echo "no changes"
  exit 0
fi
echo "${#paths[@]} changed paths"

batch=()
batch_bytes=0
flush() {
  [ "${#batch[@]}" -eq 0 ] && return
  git add -A -- "${batch[@]}"
  git commit -q -m "sync $(date -u +%F) batch (${#batch[@]} files)"
  git push -q origin HEAD:main
  echo "pushed batch: ${#batch[@]} files, $((batch_bytes / 1024 / 1024)) MiB"
  batch=()
  batch_bytes=0
}

for p in "${paths[@]}"; do
  size=0
  [ -f "$p" ] && size=$(stat -c %s "$p")
  if [ "${#batch[@]}" -gt 0 ] && [ $((batch_bytes + size)) -gt "$MAX_BATCH" ]; then
    flush
  fi
  batch+=("$p")
  batch_bytes=$((batch_bytes + size))
done
flush
echo "all batches pushed"
