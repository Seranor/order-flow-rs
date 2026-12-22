#!/usr/bin/env bash
# Follow order-flow-mcp, the project src/flow is ported from.
#
#   scripts/upstream.sh changes  [REF]   What changed upstream since UPSTREAM_COMMIT
#   scripts/upstream.sh fixtures [REF]   Run the original's engine at REF and rewrite
#                                        tests/fixtures; then `cargo test` shows whether
#                                        the Rust port still behaves the same
#
# REF defaults to main for changes and to UPSTREAM_COMMIT for fixtures.
# Needs git; fixtures also needs Node 20+ and npm. docs/UPSTREAM.md has the full steps.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
url=${UPSTREAM_URL:-https://github.com/zadescoxp/order-flow-mcp.git}
base=$(cat UPSTREAM_COMMIT)
dir=target/upstream

[ -d "$dir/.git" ] || git clone -q "$url" "$dir"
git -C "$dir" fetch -q origin
commit_of() { git -C "$dir" rev-parse --verify -q "origin/$1^{commit}" || git -C "$dir" rev-parse --verify "$1^{commit}"; }

case "${1:-}" in
changes)
  ref=$(commit_of "${2:-main}")
  echo "$base (ported) .. $ref"
  git -C "$dir" log --oneline "$base..$ref" -- src
  git -C "$dir" diff --stat "$base..$ref" -- src
  echo "Details: git -C $dir diff $base..$ref -- src"
  ;;
fixtures)
  ref=$(commit_of "${2:-$base}")
  git -C "$dir" checkout -q --force --detach "$ref"
  # KuCoin answers 403, so it is switched off here as in this server.
  perl -pi -e 's/"kucoin-(futures|spot)", //' "$dir/src/lib/adapters/capabilities.ts"
  (cd "$dir" && npm ci --ignore-scripts --no-audit --no-fund --silent)
  cp tests/gen_fixtures.ts "$dir/"
  (cd "$dir" && ./node_modules/.bin/tsx gen_fixtures.ts "$root/tests/fixtures")
  git --no-pager diff --stat -- tests/fixtures
  echo "Fixtures come from $ref. Now run: cargo test"
  ;;
*)
  sed -n '2,12s/^# \{0,1\}//p' "$0"
  exit 2
  ;;
esac
