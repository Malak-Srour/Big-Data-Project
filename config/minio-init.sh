#!/bin/sh
# One-shot MinIO initialisation (run by the `minio-init` compose service).
# Creates the project bucket and its layer prefixes. Idempotent: safe to re-run.
#
# S3 has no real folders, so each prefix is materialised with an empty
# `.keep` object - this makes the prefixes visible in the console and in `mc ls`.
set -eu

BUCKET="${MINIO_BUCKET:-cfpb}"
PREFIXES="raw curated quarantine quality state"

echo "Waiting for MinIO at http://${MINIO_ENDPOINT} ..."
until mc alias set local "http://${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; do
  sleep 2
done

mc mb --ignore-existing "local/${BUCKET}"

for p in ${PREFIXES}; do
  printf '' | mc pipe "local/${BUCKET}/${p}/.keep" >/dev/null
  echo "  prefix ready: ${BUCKET}/${p}/"
done

echo "Bucket contents:"
mc ls "local/${BUCKET}/"
echo "minio-init: done."
