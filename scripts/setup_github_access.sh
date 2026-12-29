#!/bin/bash
# Let GitHub Actions write to the citibike dataset without a stored key.
#
# GitHub proves its identity with a short-lived token (Workload Identity
# Federation). Only the main branch of this repository is accepted, and the
# service account can only run BigQuery jobs and edit the citibike dataset.
# Safe to run more than once.
set -euo pipefail

PROJECT_ID="${GCP_PROJECT_ID:-electricity-forecast-518920}"
REPO="${GITHUB_REPO:-PratikMadnaik28/citibike-data-pipeline}"
DATASET="citibike"
POOL="github"
PROVIDER="github-actions"
ACCOUNT_NAME="citibike-pipeline"
ACCOUNT="$ACCOUNT_NAME@$PROJECT_ID.iam.gserviceaccount.com"
GCLOUD="${GCLOUD:-$HOME/google-cloud-sdk/bin/gcloud}"

gc() { "$GCLOUD" --project="$PROJECT_ID" --quiet "$@"; }

# A new service account can take a few seconds to become visible
retry() {
  local attempt
  for attempt in 1 2 3 4 5 6; do
    if "$@" >/dev/null 2>/tmp/setup_error; then return 0; fi
    sleep "${RETRY_WAIT:-10}"
  done
  cat /tmp/setup_error >&2
  return 1
}

if ! PROJECT_NUMBER=$(gc projects describe "$PROJECT_ID" --format="value(projectNumber)"); then
  echo "Cannot open project $PROJECT_ID. Run: gcloud auth login" >&2
  exit 1
fi

echo "1/6 Turning on the sign-in services"
gc services enable iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com

echo "2/6 Creating the service account"
gc iam service-accounts describe "$ACCOUNT" >/dev/null 2>&1 ||
  gc iam service-accounts create "$ACCOUNT_NAME" --display-name="Citi Bike pipeline"

echo "3/6 Allowing it to run BigQuery jobs"
retry gc projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:$ACCOUNT" --role="roles/bigquery.jobUser" --condition=None

echo "4/6 Allowing it to edit only the $DATASET dataset"
python - "$PROJECT_ID" "$DATASET" "$ACCOUNT" <<'PY'
import sys
from google.cloud import bigquery

project, dataset_id, account = sys.argv[1:]
client = bigquery.Client(project=project)
dataset = client.get_dataset(dataset_id)
entry = bigquery.AccessEntry("WRITER", "userByEmail", account)
if entry not in dataset.access_entries:
    dataset.access_entries = [*dataset.access_entries, entry]
    client.update_dataset(dataset, ["access_entries"])
PY

echo "5/6 Trusting GitHub, but only for $REPO on main"
gc iam workload-identity-pools describe "$POOL" --location=global >/dev/null 2>&1 ||
  gc iam workload-identity-pools create "$POOL" --location=global --display-name="GitHub"
gc iam workload-identity-pools providers describe "$PROVIDER" \
  --location=global --workload-identity-pool="$POOL" >/dev/null 2>&1 ||
  gc iam workload-identity-pools providers create-oidc "$PROVIDER" \
    --location=global --workload-identity-pool="$POOL" \
    --issuer-uri="https://token.actions.githubusercontent.com" \
    --attribute-mapping="google.subject=assertion.sub,attribute.repository=assertion.repository" \
    --attribute-condition="assertion.repository == '$REPO' && assertion.ref == 'refs/heads/main'"

echo "6/6 Connecting the repository to the service account"
POOL_PATH="projects/$PROJECT_NUMBER/locations/global/workloadIdentityPools/$POOL"
retry gc iam service-accounts add-iam-policy-binding "$ACCOUNT" \
  --role="roles/iam.workloadIdentityUser" \
  --member="principalSet://iam.googleapis.com/$POOL_PATH/attribute.repository/$REPO"

echo
echo "Done. Values for the GitHub workflow (these are not secrets):"
echo "  provider: $POOL_PATH/providers/$PROVIDER"
echo "  account:  $ACCOUNT"
