#!/bin/bash
# Initialize Airflow

echo "Initializing Apache Airflow..."

# Set Airflow home
export AIRFLOW_HOME=./airflow

# Initialize database
airflow db init

# Create admin user
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@flywise.com \
    --password admin

echo "Airflow initialized successfully!"
echo "Username: admin"
echo "Password: admin"
echo "Run 'airflow webserver' and 'airflow scheduler' to start"
