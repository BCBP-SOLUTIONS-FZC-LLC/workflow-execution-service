#!/usr/bin/env bash
# Floci ready-hook: provisions the local event topology the API's publisher needs.
# Runs on container start through the volume mount at /etc/floci/init/ready.d/.
#
# Creates:
#   1 SNS topic      wf-workflow-events
#   1 Glue registry  wf-workflow-events
#   18 Glue schemas  one per produced event, registered from the JSON Schema files in
#                    internal/eventschema (mounted read-only at /etc/floci/init/schemas),
#                    so the real Glue wire-format codec runs locally. The inbound schemas
#                    (*_inbound.json) belong to their producers and are not registered.
#
# With AWS_USE_STUB=false the API then publishes to this topic and encodes against this registry
# (execution LLD §6.6, §6.8).

set -euo pipefail

AWS_REGION=us-east-1
SCHEMAS_DIR=/etc/floci/init/schemas
TOPIC=wf-workflow-events
REGISTRY=wf-workflow-events

# The AWS CLI of the floci compat image defaults to us-east-1 whatever FLOCI_DEFAULT_REGION says,
# and floci treats a region as an isolation boundary, so pin both variables.
export AWS_DEFAULT_REGION="$AWS_REGION"
export AWS_REGION="$AWS_REGION"

# workflow_task_sla_warning.json -> WorkflowTaskSlaWarning
event_name() {
  local base="${1%.json}" out="" part
  IFS=_ read -ra parts <<<"$base"
  for part in "${parts[@]}"; do out+="$(tr '[:lower:]' '[:upper:]' <<<"${part:0:1}")${part:1}"; done
  printf '%s' "$out"
}

aws sns create-topic --name "$TOPIC" >/dev/null
aws glue create-registry --registry-name "$REGISTRY" >/dev/null

count=0
for file in "$SCHEMAS_DIR"/*.json; do
  name="$(basename "$file")"
  case "$name" in *_inbound.json) continue ;; esac
  aws glue create-schema \
    --registry-id "RegistryName=${REGISTRY}" \
    --schema-name "$(event_name "$name")" \
    --data-format JSON \
    --compatibility BACKWARD \
    --schema-definition "file://${file}" >/dev/null
  count=$((count + 1))
done

echo "floci init: topic ${TOPIC}, registry ${REGISTRY}, ${count} schemas (expected 18)"
