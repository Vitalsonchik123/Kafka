#!/usr/bin/env bash
set -e
for f in config/connect/*.json; do
  echo "-> $f"
  curl -s -X POST http://localhost:8083/connectors \
    -H "Content-Type: application/json" -d @"$f"
  echo
done
