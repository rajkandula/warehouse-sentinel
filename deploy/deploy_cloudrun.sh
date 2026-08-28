#!/usr/bin/env bash
# Deploy Warehouse Sentinel to Cloud Run.
#
#   ./deploy/deploy_cloudrun.sh <PROJECT_ID> [REGION]
#
# Scales to zero when idle, and caps max instances so a runaway audit cannot
# drain your credits.
set -euo pipefail

PROJECT="${1:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${2:-us-central1}"
SERVICE="warehouse-sentinel"
SA_EMAIL="sentinel-runtime@${PROJECT}.iam.gserviceaccount.com"

if [[ -z "${PROJECT}" || "${PROJECT}" == "(unset)" ]]; then
  echo "error: no project. Usage: ./deploy/deploy_cloudrun.sh <PROJECT_ID> [REGION]" >&2
  exit 1
fi

echo "==> Deploying ${SERVICE} to ${PROJECT}/${REGION}"

gcloud run deploy "${SERVICE}" \
  --project="${PROJECT}" \
  --region="${REGION}" \
  --source=. \
  --service-account="${SA_EMAIL}" \
  --memory=2Gi \
  --cpu=2 \
  --timeout=3600 \
  --concurrency=20 \
  --min-instances=0 \
  --max-instances=5 \
  --allow-unauthenticated \
  --set-env-vars="\
SENTINEL_BACKEND=cloud,\
GOOGLE_GENAI_USE_VERTEXAI=true,\
GOOGLE_CLOUD_PROJECT=${PROJECT},\
GOOGLE_CLOUD_LOCATION=global,\
SENTINEL_MODEL=gemini-3.5-flash,\
SENTINEL_CONCURRENCY=6,\
SENTINEL_TOKEN_BUDGET=400000,\
SENTINEL_OTEL=true"

URL=$(gcloud run services describe "${SERVICE}" --project="${PROJECT}" \
        --region="${REGION}" --format='value(status.url)')

cat <<EOF

Deployed.

  Dashboard : ${URL}
  Health    : ${URL}/api/health

Smoke test:
  curl -s ${URL}/api/health | python3 -m json.tool

Remember to delete the service after recording your demo:
  gcloud run services delete ${SERVICE} --region=${REGION} --project=${PROJECT}
EOF
