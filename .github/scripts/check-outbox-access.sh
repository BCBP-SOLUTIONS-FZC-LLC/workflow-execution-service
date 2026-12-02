#!/usr/bin/env bash
# Enforces that platform-events' outbox tables (outbox_events, outbox_dead_letters) are never written by
# hand-rolled SQL: every write goes through outbox.Enqueue (OutboxRepo.Enqueue inside the caller's
# transaction) and the relay (outbox.Runner: publish, back off, dead-letter, PrunePublished).
#
# Reads are allowed. The library has no read API, and this service reads its own audit trail from
# outbox_events (a by-instance event list, and the existence checks that make an Activity retry-safe), in
# db/queries/outbox_events.sql. A read never changes what the relay or the library guarantees.
#
# Detection: Go raw-string (backtick) literals and sqlc query files only, not prose, so a comment that
# describes the mechanism does not trip the check. A literal that INSERTs INTO, UPDATEs, DELETEs FROM or
# TRUNCATEs an outbox table is a violation.
#
# Scope: cmd/ and internal/ production Go files (the sqlc-generated directory excluded) and db/queries/.
# Migrations are not scanned: they add this service's own indexes and row-level-security policies on the
# library-owned tables, which is DDL and not a data write.
set -euo pipefail

python3 - <<'PYEOF'
import re
import sys
from pathlib import Path

GENERATED = "internal/adapter/outbound/postgres/db/"
WRITE_RE = re.compile(
    r'\b(insert\s+into|update|delete\s+from|truncate(\s+table)?)\s+(public\.)?outbox_(events|dead_letters)\b',
    re.IGNORECASE)
BACKTICK_RE = re.compile(r'`([^`]*)`', re.DOTALL)
violations = []

for root in ("cmd", "internal"):
    for path in sorted(Path(root).rglob("*.go")):
        posix = path.as_posix()
        if posix.endswith("_test.go") or posix.startswith(GENERATED):
            continue
        text = path.read_text(encoding="utf-8")
        for m in BACKTICK_RE.finditer(text):
            if WRITE_RE.search(m.group(1)):
                violations.append(f"{posix}:{text.count(chr(10), 0, m.start()) + 1}")

for path in sorted(Path("db/queries").glob("*.sql")):
    if WRITE_RE.search(path.read_text(encoding="utf-8")):
        violations.append(path.as_posix())

if violations:
    for v in violations:
        print(f"::error file={v}::hand-rolled SQL write against platform-events' outbox tables; "
              "use outbox.Enqueue through port.OutboxRepository, and let the relay publish, dead-letter and prune")
    print(f"\n{len(violations)} violation(s). See .github/scripts/check-outbox-access.sh for the rationale.")
    sys.exit(1)

print("  ok  no hand-rolled SQL writes against outbox_events / outbox_dead_letters")
PYEOF
