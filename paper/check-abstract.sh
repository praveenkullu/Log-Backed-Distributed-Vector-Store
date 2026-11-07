#!/usr/bin/env bash
# Mechanical abstract check (M12): every keyword appears verbatim in the title or abstract.
# Keyword 5 is "partition placement" because F6 (shard rebalancing) did not ship.
set -euo pipefail
cd "$(dirname "$0")"
text=$(sed -n '/\\title{/,/\\author{/p; /\\begin{abstract}/,/\\end{abstract}/p' main.tex | grep -v '^%' | tr '\n' ' ')
fail=0
for kw in "approximate nearest neighbor search" "distributed vector search" "streaming index updates" \
          "index freshness" "partition placement" "fault tolerance"; do
  n=$(grep -oi "$kw" <<<"$text" | wc -l)
  printf '%-40s %s\n' "$kw" "$n"; [ "$n" -gt 0 ] || fail=1
done
grep -qi "simulated nodes on one host" <<<"$text" || { echo "host setup not named"; fail=1; }
if grep -qi "shard rebalancing" <<<"$text"; then echo "shard rebalancing named but F6 did not ship"; fail=1; fi
grep -qi 'todo' <<<"$text" && { echo "abstract still has TODOs"; fail=1; }
exit $fail
