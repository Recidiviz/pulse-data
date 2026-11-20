#!/usr/bin/env bash
#
# Moves every google_monitoring_uptime_check_config resource out of a project's main
# Terraform state and into the state of the temporary-uptime-checks Atmos component.
#
# The move edits the two state files directly and never calls the Uptime API, which
# rejects every request for projects inside an Assured Workloads folder. See
# recidiviz/tools/deploy/atmos/components/terraform/temporary-uptime-checks/README.md.
#
# Usage:
#   ./recidiviz/tools/deploy/oneoffs/migrate_uptime_checks_to_atmos.sh <project_id> [--execute]
#
# Without --execute the script builds both new state files in a local directory,
# prints what would move, and uploads nothing.

set -euo pipefail

PROJECT_ID="${1:?Usage: $0 <project_id> [--execute]}"
EXECUTE="${2:-}"

RESOURCE_TYPE="google_monitoring_uptime_check_config"
MAIN_STATE_BUCKET="gs://${PROJECT_ID}-tf-state"
MAIN_STATE_URL="${MAIN_STATE_BUCKET}/default.tfstate"
MAIN_LOCK_URL="${MAIN_STATE_BUCKET}/default.tflock"
COMPONENT_STATE_URL="gs://recidiviz-devops-tf-state/projects/${PROJECT_ID}/temporary-uptime-checks/default.tfstate"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/uptime-check-state-migration-${PROJECT_ID}.XXXXXX")"
chmod 700 "${WORK_DIR}"
MAIN_STATE_BACKUP="${WORK_DIR}/main.backup.tfstate"
MAIN_STATE="${WORK_DIR}/main.tfstate"
COMPONENT_STATE="${WORK_DIR}/component.tfstate"
# terraform state mv only honors -state and -state-out when it runs with the local
# backend, so it runs from a directory that holds no Terraform configuration.
EMPTY_CONFIG_DIR="${WORK_DIR}/empty"
mkdir "${EMPTY_CONFIG_DIR}"

function count_uptime_checks {
  jq --arg type "${RESOURCE_TYPE}" \
    '[.resources[] | select(.type == $type) | .instances[]] | length' "$1"
}

if gcloud storage ls "${MAIN_LOCK_URL}" >/dev/null 2>&1; then
  echo "State lock [${MAIN_LOCK_URL}] exists, so a Terraform run holds the main state." >&2
  echo "Wait for it to finish and rerun this script." >&2
  exit 1
fi

if gcloud storage ls "${COMPONENT_STATE_URL}" >/dev/null 2>&1; then
  echo "Component state [${COMPONENT_STATE_URL}] already exists." >&2
  echo "The migration has already run for [${PROJECT_ID}]; nothing to do." >&2
  exit 1
fi

MAIN_STATE_GENERATION="$(gcloud storage objects describe "${MAIN_STATE_URL}" --format='value(generation)')"
gcloud storage cp "${MAIN_STATE_URL}#${MAIN_STATE_GENERATION}" "${MAIN_STATE_BACKUP}" >/dev/null
cp "${MAIN_STATE_BACKUP}" "${MAIN_STATE}"

EXPECTED_COUNT="$(count_uptime_checks "${MAIN_STATE}")"
if [[ "${EXPECTED_COUNT}" -eq 0 ]]; then
  echo "Found no [${RESOURCE_TYPE}] instances in [${MAIN_STATE_URL}]; nothing to do." >&2
  exit 1
fi

RESOURCE_ADDRESSES="$(jq -r --arg type "${RESOURCE_TYPE}" \
  '.resources[] | select(.type == $type and .mode == "managed" and (.module // "") == "") | "\(.type).\(.name)"' \
  "${MAIN_STATE}" | sort -u)"

echo "Moving [${EXPECTED_COUNT}] uptime check instances for [${PROJECT_ID}]:"
while read -r RESOURCE_ADDRESS; do
  echo "  ${RESOURCE_ADDRESS}"
  terraform -chdir="${EMPTY_CONFIG_DIR}" state mv \
    -state="${MAIN_STATE}" \
    -state-out="${COMPONENT_STATE}" \
    "${RESOURCE_ADDRESS}" "${RESOURCE_ADDRESS}" >/dev/null
done <<< "${RESOURCE_ADDRESSES}"

REMAINING_COUNT="$(count_uptime_checks "${MAIN_STATE}")"
MOVED_COUNT="$(count_uptime_checks "${COMPONENT_STATE}")"
if [[ "${REMAINING_COUNT}" -ne 0 || "${MOVED_COUNT}" -ne "${EXPECTED_COUNT}" ]]; then
  echo "Expected to move [${EXPECTED_COUNT}] instances, but moved [${MOVED_COUNT}] and left [${REMAINING_COUNT}] behind." >&2
  echo "Nothing was uploaded. Inspect [${WORK_DIR}]." >&2
  exit 1
fi

OTHER_RESOURCES_BEFORE="$(jq --arg type "${RESOURCE_TYPE}" '[.resources[] | select(.type != $type)] | length' "${MAIN_STATE_BACKUP}")"
OTHER_RESOURCES_AFTER="$(jq '.resources | length' "${MAIN_STATE}")"
if [[ "${OTHER_RESOURCES_BEFORE}" -ne "${OTHER_RESOURCES_AFTER}" ]]; then
  echo "Main state held [${OTHER_RESOURCES_BEFORE}] other resources before the move and [${OTHER_RESOURCES_AFTER}] after." >&2
  echo "Nothing was uploaded. Inspect [${WORK_DIR}]." >&2
  exit 1
fi

echo "Main state keeps [${OTHER_RESOURCES_AFTER}] other resources; component state holds [${MOVED_COUNT}] uptime check instances."

if [[ "${EXECUTE}" != "--execute" ]]; then
  echo "Dry run: uploaded nothing. New state files are in [${WORK_DIR}]."
  echo "Delete that directory when done; state files contain secrets."
  exit 0
fi

# The generation preconditions make each upload fail instead of overwriting a state
# file that changed after this script read it.
gcloud storage cp --if-generation-match=0 "${COMPONENT_STATE}" "${COMPONENT_STATE_URL}"
gcloud storage cp --if-generation-match="${MAIN_STATE_GENERATION}" "${MAIN_STATE}" "${MAIN_STATE_URL}"

echo "Migrated. To undo, restore the previous main state and delete the component state:"
echo "  gcloud storage cp '${MAIN_STATE_URL}#${MAIN_STATE_GENERATION}' '${MAIN_STATE_URL}'"
echo "  gcloud storage rm '${COMPONENT_STATE_URL}'"
rm -rf "${WORK_DIR}"
