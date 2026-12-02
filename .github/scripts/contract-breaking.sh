#!/usr/bin/env bash
# Reports the breaking changes each spec makes against its version on
# CONTRACT_BASE_REF (default origin/main). It notifies and never fails on a
# breaking change: every break is listed, and in CI one warning annotation per
# spec names the count. It fails only when oasdiff cannot compare the specs or
# the base ref does not exist. A spec not on the base ref yet is new. OASDIFF
# overrides the oasdiff binary.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
specs=(api/internal-openapi.yaml)
base_ref="${CONTRACT_BASE_REF:-origin/main}"
oasdiff="${OASDIFF:-$root/.tools/oasdiff}"

if ! git -C "$root" rev-parse --verify --quiet "$base_ref^{commit}" >/dev/null; then
  echo "✗ $base_ref is not a ref here; fetch it first" >&2
  exit 1
fi
base="$(mktemp)"
trap 'rm -f "$base"' EXIT
for spec in "${specs[@]}"; do
  if ! git -C "$root" show "$base_ref:$spec" >"$base" 2>/dev/null; then
    echo "… $spec is not on $base_ref yet: a new contract, nothing to break"
    continue
  fi
  if ! report="$("$oasdiff" breaking "$base" "$root/$spec" 2>&1)"; then
    echo "✗ oasdiff could not compare $spec against $base_ref" >&2
    echo "$report" >&2
    exit 1
  fi
  if [ -z "$report" ]; then
    echo "✓ no breaking change to $spec against $base_ref"
    continue
  fi
  count="$(printf '%s\n' "$report" | grep -cE '^(error|warning)[[:space:]]' || true)"
  echo "::warning title=Breaking change report::$spec makes $count breaking change(s) against $base_ref; announce them to its callers (CHANGELOG Migration bullet)"
  echo "$report"
done
