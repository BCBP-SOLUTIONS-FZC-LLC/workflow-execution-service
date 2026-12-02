#!/usr/bin/env bash
# Enforces the Enterprise Platform Events Standard: every event publication, outbox write, consumer
# dedup and events-metric initialisation passes through platform-events/v2, and each seam is called from
# exactly one place.
#
# It complements check-forbidden-events-bypass.sh (WHAT may be used: no AWS SDK, no hand-built envelope,
# no hand-written outbox or inbox SQL) with the structural rule of WHERE the platform-events seams are
# called from, so a second writer or a second dedup ledger cannot appear.
#
# Rules:
#   1. Only these files import platform-events' outbox package: cmd/server/{app,wire,migrate}.go (the
#      relay and the schema) and internal/adapter/outbound/postgres/outbox_repo.go (the one writer,
#      reached through port.OutboxRepository inside the caller's transaction).
#   2. Only cmd/server/migrate.go and internal/adapter/outbound/eventbus/inbox.go import the inbox
#      package, and inbox.NewStore is called only in eventbus/inbox.go: one dedup ledger, one consumer
#      naming.
#   3. events.NewSNSPublisher is called only in cmd/server/infra.go, and outbox.NewRunner only in
#      cmd/server/wire.go: one publisher and one relay.
#   4. events.NewEnvelope is called only in internal/core/service/helpers.go (domain events) and
#      internal/adapter/outbound/postgres/outbox_repo.go (the signal record).
#   5. events.Init (the platform-events metrics identity) is called only from internal/observability.
#
# Scope: cmd/ and internal/, production Go files.
set -euo pipefail

python3 - <<'PYEOF'
import re
import sys
from pathlib import Path

ROOTS = ["cmd", "internal"]
GENERATED = "internal/adapter/outbound/postgres/db/"
errors = []


def production_files():
    for root in ROOTS:
        for path in sorted(Path(root).rglob("*.go")):
            posix = path.as_posix()
            if posix.endswith("_test.go") or posix.startswith(GENERATED) or "/mocks/" in posix:
                continue
            yield posix, path.read_text(encoding="utf-8")


def scan(pattern, message, allowed):
    regex = re.compile(pattern)
    for posix, text in production_files():
        if posix in allowed:
            continue
        for number, line in enumerate(text.splitlines(), 1):
            if line.strip().startswith("//"):
                continue
            if regex.search(line):
                errors.append(f"{posix}:{number}: {message}")


scan(r'"github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/outbox"',
     "imports platform-events' outbox package; the outbox has one writer and one relay",
     {"cmd/server/app.go", "cmd/server/wire.go", "cmd/server/migrate.go",
      "internal/adapter/outbound/postgres/outbox_repo.go"})
scan(r'"github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/inbox"',
     "imports platform-events' inbox package; dedup has one ledger",
     {"cmd/server/migrate.go", "internal/adapter/outbound/eventbus/inbox.go"})
scan(r'\binbox\.NewStore\s*\(', "inbox.NewStore outside eventbus/inbox.go: a second dedup ledger",
     {"internal/adapter/outbound/eventbus/inbox.go"})
scan(r'\bevents\.NewSNSPublisher\s*\(', "events.NewSNSPublisher outside cmd/server/infra.go",
     {"cmd/server/infra.go"})
scan(r'\boutbox\.NewRunner\s*\(', "outbox.NewRunner outside cmd/server/wire.go",
     {"cmd/server/wire.go"})
scan(r'\bevents\.NewEnvelope(\[[^\]]*\])?\s*\(', "events.NewEnvelope outside the two sanctioned builders",
     {"internal/core/service/helpers.go", "internal/adapter/outbound/postgres/outbox_repo.go"})
scan(r'\bevents\.Init(Metrics)?\s*\(', "events metrics identity initialised outside internal/observability",
     {"internal/observability/telemetry.go"})

if errors:
    for e in errors:
        print(f"::error::{e}")
    print(f"\n{len(errors)} violation(s). See .github/scripts/check-events-platform.sh for the rules.")
    sys.exit(1)

print("  ok  events: one outbox writer and relay, one dedup ledger, one publisher, one envelope builder pair")
PYEOF
