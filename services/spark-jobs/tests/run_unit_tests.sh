#!/usr/bin/env bash
# Run the in-memory Spark test suites one after another and print a short result per suite.
# Usage (repository root, PowerShell):
#   docker compose -f infra/docker-compose.yml --env-file .env run --rm --no-deps spark `
#     bash services/spark-jobs/tests/run_unit_tests.sh
failed=0
for suite in run_tests test_scope_regressions test_agronomy test_region; do
  echo "== ${suite}"
  /opt/spark/bin/spark-submit "services/spark-jobs/tests/${suite}.py" > "/tmp/${suite}.log" 2>&1
  code=$?
  grep -v -E ' (INFO|WARN) ' "/tmp/${suite}.log" | tail -15
  echo "exit=${code}"
  [ "${code}" -eq 0 ] || failed=1
done
exit "${failed}"
