#!/usr/bin/env bash
# One-time Google Cloud setup for Warehouse Sentinel.
#
#   ./deploy/setup_gcp.sh <PROJECT_ID> [REGION]
#
# Enables the required APIs, creates the Firestore database, the Pub/Sub topic
# and subscription, and a least-privilege runtime service account.
set -euo pipefail

PROJECT="${1:?usage: setup_gcp.sh <PROJECT_ID> [REGION]}"
REGION="${2:-us-central1}"
SA="sentinel-runtime"
SA_EMAIL="${SA}@${PROJECT}.iam.gserviceaccount.com"

echo "==> Project: ${PROJECT}   Region: ${REGION}"
gcloud config set project "${PROJECT}" >/dev/null

echo "==> Enabling APIs (this takes a minute)"
gcloud services enable \
  run.googleapis.com \
  aiplatform.googleapis.com \
  firestore.googleapis.com \
  pubsub.googleapis.com \
  bigquery.googleapis.com \
  cloudbuild.googleapis.com \
  artifactregistry.googleapis.com \
  cloudtrace.googleapis.com

echo "==> Firestore (Native mode)"
gcloud firestore databases create --location="${REGION}" 2>/dev/null \
  || echo "    database already exists, continuing"

echo "==> Pub/Sub topic + subscription"
gcloud pubsub topics create sentinel-tasks 2>/dev/null || echo "    topic exists"
gcloud pubsub subscriptions create sentinel-tasks-sub \
  --topic=sentinel-tasks --ack-deadline=300 2>/dev/null || echo "    subscription exists"

echo "==> Runtime service account (least privilege)"
gcloud iam service-accounts create "${SA}" \
  --display-name="Warehouse Sentinel runtime" 2>/dev/null || echo "    service account exists"

for ROLE in \
  roles/aiplatform.user \
  roles/datastore.user \
  roles/pubsub.editor \
  roles/bigquery.dataViewer \
  roles/bigquery.jobUser \
  roles/cloudtrace.agent
do
  gcloud projects add-iam-policy-binding "${PROJECT}" \
    --member="serviceAccount:${SA_EMAIL}" --role="${ROLE}" \
    --condition=None >/dev/null
  echo "    granted ${ROLE}"
done

cat <<EOF

Setup complete.

  Service account : ${SA_EMAIL}
  Next            : ./deploy/deploy_cloudrun.sh ${PROJECT} ${REGION}

Note: the runtime account has NO storage-write or data-modify role. Sentinel
reads your warehouse and writes only its own findings.
EOF
