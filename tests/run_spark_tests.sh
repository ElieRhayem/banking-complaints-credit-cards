
#!/usr/bin/env bash
set -euo pipefail

cd /workspace

SPARK_HOME="${SPARK_HOME:-/opt/spark}"

PY4J_ZIP=$(find "$SPARK_HOME/python/lib" \
    -maxdepth 1 \
    -name 'py4j-*-src.zip' \
    -print -quit)

if [ -z "$PY4J_ZIP" ]; then
    echo "ERROR: Py4J library not found."
    exit 1
fi

export PYTHONPATH="$SPARK_HOME/python:$PY4J_ZIP:${PYTHONPATH:-}"

echo "=== RUNNING SPARK TRANSFORMATION TESTS ==="

python3 -m unittest discover \
    -s tests \
    -p "test_spark_transformations.py" \
    -v

echo "=== RUNNING PRODUCTION QUALITY GATE TESTS ==="

python3 -m unittest discover \
    -s tests \
    -p "test_production_quality_gate.py" \
    -v

echo "SPARK_TESTS_SUCCESS"
