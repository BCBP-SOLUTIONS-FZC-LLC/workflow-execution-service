#!/usr/bin/env bash
# PreToolUse guard (Edit|Write|MultiEdit): blocks edits that CI would reject later.
# Exit 2 = block; stderr is fed back to Claude as the reason.
#   1. .env             local secrets and config; edit .env.example instead.
#   2. Generated code   the sqlc output and the mocks are regenerated, never edited (make generate, make mock).
#   3. Migrations       a migration already on origin/main is immutable; add a new NNNNNN_<name>.{up,down}.sql.
#   4. Tenant GUC       a session-level `SET app.tenant_id` leaks the tenant across PgBouncer backends.
#   5. check-database-access.sh    another driver, direct pool construction, a pgcommon.Config{} literal.
#   6. check-forbidden-events-bypass.sh   the AWS SNS/SQS SDK, a hand-built events.Envelope, SQL on processed_events.
#   7. check-outbox-access.sh      SQL that writes outbox_events or outbox_dead_letters.
#   8. check-events-platform.sh    the platform-events outbox or inbox package imported outside its one place.
#   9. Platform libraries   log, log/slog, zap, otel sdk/exporters, prometheus/client_golang (outside internal/observability).
#  10. .go-arch-lint.yml    internal/core and internal/workflow importing an adapter; cmd/connector-worker importing the Temporal SDK.
# Only the text being written is checked (Write content, Edit new_string).
# Fails closed: any unexpected error (missing jq, bad JSON) blocks the edit.
# Best-effort only: file changes made through Bash are not seen; CI and `make platform-guards` are the gate.
set -euo pipefail
trap 'echo "guard-invariants.sh failed unexpectedly (line $LINENO); edit blocked. Install jq or fix the hook." >&2; exit 2' ERR

command -v jq >/dev/null || { echo "guard-invariants.sh needs jq (brew install jq); edit blocked." >&2; exit 2; }

input=$(cat)
file=$(jq -r '.tool_input.file_path // empty' <<<"$input")
[ -z "$file" ] && exit 0

# Normalise: absolute, symlinks resolved on the existing parent dir (the file itself may not exist yet),
# so /var vs /private/var and relative paths match.
case "$file" in /*) ;; *) file="${CLAUDE_PROJECT_DIR:-$PWD}/$file" ;; esac
dir=$(dirname "$file")
while [ ! -d "$dir" ]; do dir=$(dirname "$dir"); done
file="$(cd "$dir" && pwd -P)${file#"$dir"}"
path="/${file#/}"
base=$(basename "$path")

content=$(jq -r '[.tool_input.content, .tool_input.new_string, (.tool_input.edits // [] | .[].new_string)] | map(select(. != null)) | join("\n")' <<<"$input")
code=$(grep -v '^[[:space:]]*//' <<<"$content" || true)

block() { echo "Blocked ($1): $2" >&2; exit 2; }

# 1. .env
[[ "$base" == ".env" ]] && block ".env" ".env holds local config and secrets and is not edited by Claude. Edit .env.example instead, or ask the user to change .env."

# 2. Generated code
if [[ "$path" == */internal/adapter/outbound/postgres/db/* ]]; then
  block "generated" "the sqlc output is regenerated, not edited. Change db/queries/*.sql or the migrations and run make generate."
fi
if [[ "$path" == */internal/core/port/mocks/* ]]; then
  block "generated" "the mocks are regenerated, not edited. Change the port interface and run make mock."
fi

# 3. A migration that exists on origin/main is immutable.
if [[ "$path" == */db/migrations/*.sql ]]; then
  if top=$(git -C "$dir" rev-parse --show-toplevel 2>/dev/null); then
    top=$(cd "$top" && pwd -P)
    rel="${file#"$top"/}"
    if git -C "$top" cat-file -e "origin/main:$rel" 2>/dev/null; then
      block "migration" "$base is already on main; migrations are forward-only. Add a new NNNNNN_<name>.{up,down}.sql (the next number after the highest in db/migrations) instead of changing it."
    fi
  fi
fi

is_prod_go=false
if [[ "$path" == *.go && "$path" != *_test.go && ( "$path" == */cmd/* || "$path" == */internal/* ) && "$path" != */test/* ]]; then
  is_prod_go=true
fi

# 4. A session-level SET app.tenant_id.
if [[ ( "$path" == *.go || "$path" == *.sql ) && ( "$path" == */cmd/* || "$path" == */internal/* || "$path" == */db/* ) ]] \
  && grep -E '\bSET[[:space:]]+("?app\.tenant_id"?)[[:space:]]*=' <<<"$content" | grep -v 'SET LOCAL' | grep -qv 'set_config'; then
  block "tenant-guc" "a session-level SET app.tenant_id leaks the tenant across PgBouncer backends. Bind the GUC with pgcommon.WithGUCSet on the context and run inside RunInTx (transaction-local)."
fi

# 7. Hand-rolled SQL that writes the outbox tables (Go raw strings and .sql files).
if [[ ( "$path" == *.go && "$is_prod_go" == true ) || "$path" == */db/queries/*.sql ]] \
  && grep -Eiq '\b(insert[[:space:]]+into|update|delete[[:space:]]+from|truncate([[:space:]]+table)?)[[:space:]]+(public\.)?outbox_(events|dead_letters)\b' <<<"$content"; then
  block "check-outbox-access" "outbox_events and outbox_dead_letters are written only by platform-events. Enqueue through port.OutboxRepository inside the caller's transaction and let the relay publish, dead-letter and prune."
fi

if $is_prod_go; then
  # 5. check-database-access.sh
  if grep -Eq '"(database/sql|github\.com/lib/pq|github\.com/jmoiron/sqlx|github\.com/jackc/pgx/v5/stdlib)"' <<<"$code"; then
    block "check-database-access" "database access goes through platform-pgcommon and pgx only: no database/sql, lib/pq, sqlx or pgx/stdlib."
  fi
  if grep -Eq '\bpgxpool\.(New|NewWithConfig|Connect|ParseConfig)[[:space:]]*\(|\bpgx\.(Connect|ConnectConfig|ParseConfig)[[:space:]]*\(' <<<"$code"; then
    block "check-database-access" "construct pools only with pgcommon.NewPool, from a config that starts at pgpool.Base."
  fi
  if grep -Eq '\bpgcommon\.Config\{' <<<"$code"; then
    block "check-database-access" "no pgcommon.Config literal: start every pool's config from pgpool.Base (internal/adapter/outbound/pgpool)."
  fi
  # 6. check-forbidden-events-bypass.sh
  if grep -Eq '"github\.com/aws/aws-sdk-go-v2/service/(sns|sqs)(/[a-z0-9]+)*"' <<<"$code"; then
    block "events-bypass" "events are published through the outbox and events.NewSNSPublisher (cmd/server/infra.go) and received over the internal event routes; this service imports no SNS or SQS SDK."
  fi
  if grep -Eq '\bevents\.Envelope(\[[^]]*\])?\{[[:space:]]*[^}[:space:]]' <<<"$code"; then
    block "events-bypass" "build an envelope with events.NewEnvelope, which defaults its id, time and schema version; an empty zero value is the only literal allowed."
  fi
  if grep -Eiq '\b(from|into|update|join|delete[[:space:]]+from|truncate)[[:space:]]+(public\.)?processed_events\b' <<<"$content"; then
    block "events-bypass" "processed_events is read and written only by platform-events' inbox.Store (internal/adapter/outbound/eventbus/inbox.go)."
  fi
  # 8. check-events-platform.sh
  if [[ "$path" != */cmd/server/app.go && "$path" != */cmd/server/wire.go && "$path" != */cmd/server/migrate.go \
     && "$path" != */internal/adapter/outbound/postgres/outbox_repo.go ]] \
    && grep -Eq '"github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/outbox"' <<<"$code"; then
    block "events-platform" "the platform-events outbox package is imported only by the relay wiring (cmd/server) and by postgres/outbox_repo.go, the one writer. Enqueue through port.OutboxRepository."
  fi
  if [[ "$path" != */cmd/server/migrate.go && "$path" != */internal/adapter/outbound/eventbus/inbox.go ]] \
    && grep -Eq '"github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/inbox"' <<<"$code"; then
    block "events-platform" "the platform-events inbox package is imported only by eventbus/inbox.go, the one dedup ledger, and by the schema step in cmd/server/migrate.go."
  fi
  # 9. Platform libraries
  if grep -Eq '"(log|log/slog|go\.uber\.org/zap)"' <<<"$code"; then
    block "platform-libraries" "logs go through platform-gincommon's logger (port.Logger) only."
  fi
  if grep -Eq '"go\.opentelemetry\.io/otel/(sdk|exporters)[^"]*"' <<<"$code"; then
    block "platform-libraries" "the tracing pipeline is initialised by platform-gincommon only."
  fi
  if [[ "$path" != */internal/observability/* ]] && grep -Eq '"github\.com/prometheus/client_golang[^"]*"' <<<"$code"; then
    block "platform-libraries" "collectors are built in internal/observability with platform-gincommon constructors."
  fi
  # 10. Clean Architecture
  if [[ "$path" == */internal/core/* ]]; then
    hits=$(grep -Eo '"github\.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/(adapter|workflow)[^"]*"' <<<"$code" || true)
    if [ -n "$hits" ]; then
      block "arch-lint" "internal/core must not import an adapter or the workflow package ($(tr '\n' ' ' <<<"$hits")). Add a port interface in internal/core/port and implement it in the adapter."
    fi
  fi
  if [[ "$path" == */internal/workflow/* ]]; then
    if grep -Eq '"github\.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter[^"]*"' <<<"$code"; then
      block "arch-lint" "internal/workflow never imports an adapter; cmd/worker registers the Activities at runtime."
    fi
  fi
  if [[ "$path" == */cmd/connector-worker/* ]] && grep -Eq '"go\.temporal\.io/sdk[^"]*"' <<<"$code"; then
    block "connector-worker" "cmd/connector-worker never imports the Temporal SDK; it reports outcomes over the API server's internal /connector-tasks endpoints."
  fi
fi

exit 0
