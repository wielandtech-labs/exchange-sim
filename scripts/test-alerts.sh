#!/usr/bin/env bash
# Runs the unit tests of the Helm chart's alerts. Needs helm and Docker.
set -euo pipefail
cd "$(dirname "$0")/.."

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

# promtool reads the rule groups without the Kubernetes object around them, which
# is everything below the top-level "spec:", indented by two.
helm template exchange-sim deploy/helm/exchange-sim \
  --api-versions monitoring.coreos.com/v1/PrometheusRule \
  --show-only templates/prometheusrule.yaml |
  sed -n '/^spec:/,$ { /^spec:/d; s/^  //; p; }' >"$dir/alerts.yaml"
cp deploy/monitoring/alerts_test.yaml "$dir/"
chmod -R a+rX "$dir" # Prometheus's image runs as another user.

image=$(sed -n 's/^ *image: \(prom\/prometheus:.*\)/\1/p' compose.yaml)
docker run --rm -v "$dir:/alerts:ro" --entrypoint promtool "$image" \
  test rules /alerts/alerts_test.yaml
