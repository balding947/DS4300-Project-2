#!/usr/bin/env bash
# Runs the complete ELT pipeline (Steps 2-7) inside the `pipeline` container.
# Each step is its own Python module so it can also be re-run on its own, e.g.
#   docker compose run --rm pipeline python -m pipeline.step4_clean
set -euo pipefail
cd /app

# Where the AWS calls go: Floci (the local emulator docker compose starts) or real AWS.
if [ -n "${AWS_ENDPOINT_URL:-}" ]; then TARGET=floci; else TARGET=aws; fi

mkdir -p docs/generated
TIMINGS=docs/generated/pipeline_run_timings.csv
echo "step,module,started_utc,finished_utc,seconds,aws_target" > "$TIMINGS"

run_step() {  # run_step "<label>" <python module>
  printf '\n==================== %s ====================\n' "$1"
  local t0 s0
  t0=$(date -u +%s); s0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  python -m "$2"
  echo "\"$1\",$2,$s0,$(date -u +%Y-%m-%dT%H:%M:%SZ),$(( $(date -u +%s) - t0 )),$TARGET" >> "$TIMINGS"
}

run_step "Preflight | AWS endpoint (Floci), credentials and bucket"   pipeline.preflight
run_step "Step 2 | bootstrap source systems (PostgreSQL + MongoDB)"   pipeline.step2_bootstrap_sources
run_step "Step 3 | extract from sources -> S3 bronze (raw/)"          pipeline.step3_extract_load
run_step "Step 4 | clean raw files with Spark -> Iceberg silver"      pipeline.step4_clean
run_step "Step 5 | integrate the three datasets -> Iceberg gold"      pipeline.step5_integrate
run_step "Step 6 | validate counts, keys and record traces"           pipeline.step6_validate
run_step "Step 7 | serve: Glue Data Catalog + Athena saved queries"   pipeline.step7_serve

printf '\nPipeline finished successfully. Evidence: docs/generated/, results/\n'
