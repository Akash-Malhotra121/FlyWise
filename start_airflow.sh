#!/bin/bash
source .airflow_env
export AIRFLOW_HOME=/Users/akashmalhotra/flywise/airflow

echo "Starting Airflow..."
echo "AIRFLOW_HOME: $AIRFLOW_HOME"
echo "Access UI at: http://localhost:8080"

# Check Airflow version
/Users/akashmalhotra/flywise/venv/bin/airflow version

# Try standalone first (Airflow 3.x)
if /Users/akashmalhotra/flywise/venv/bin/airflow standalone --help &>/dev/null; then
    echo "Starting Airflow 3.x in standalone mode..."
    /Users/akashmalhotra/flywise/venv/bin/airflow standalone
else
    echo "Starting Airflow 2.x..."
    /Users/akashmalhotra/flywise/venv/bin/airflow webserver -p 8080 -D
    /Users/akashmalhotra/flywise/venv/bin/airflow scheduler
fi
