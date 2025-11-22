#!/bin/bash

# Fix Airflow Path Issues Script
echo "🔧 Fixing Airflow Path Issues..."

# Get absolute path to current directory
PROJECT_DIR=$(pwd)
AIRFLOW_HOME="$PROJECT_DIR/airflow"
VENV_AIRFLOW="$PROJECT_DIR/venv/bin/airflow"

echo "📍 Project directory: $PROJECT_DIR"
echo "📍 AIRFLOW_HOME: $AIRFLOW_HOME"
echo "📍 Using Airflow from: $VENV_AIRFLOW"

# Create airflow directory
mkdir -p $AIRFLOW_HOME
mkdir -p $AIRFLOW_HOME/dags
mkdir -p $AIRFLOW_HOME/logs
mkdir -p $AIRFLOW_HOME/plugins

# Set environment variable
export AIRFLOW_HOME=$AIRFLOW_HOME

# Create minimal airflow.cfg with absolute SQLite path
echo "Creating airflow.cfg with absolute paths..."
cat > $AIRFLOW_HOME/airflow.cfg << EOF
[database]
sql_alchemy_conn = sqlite:///$AIRFLOW_HOME/airflow.db

[core]
# The home folder for airflow
airflow_home = $AIRFLOW_HOME
dags_folder = $AIRFLOW_HOME/dags
executor = SequentialExecutor
load_examples = False
default_timezone = utc

[webserver]
web_server_host = 0.0.0.0
web_server_port = 8080

[scheduler]
min_file_process_interval = 30
EOF

echo "✅ Configuration created"

# Check if venv Airflow exists
if [ ! -f "$VENV_AIRFLOW" ]; then
    echo "❌ Airflow not found in venv. Installing..."
    $PROJECT_DIR/venv/bin/pip install apache-airflow==3.1.3
fi

# Run database migration
echo "Running database migration..."
$VENV_AIRFLOW db migrate

if [ $? -eq 0 ]; then
    echo "✅ Database migrated successfully!"
else
    echo "❌ Migration failed"
    exit 1
fi

# Create admin user
echo "Creating admin user..."
$VENV_AIRFLOW users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@flywise.com \
    --password admin123 2>/dev/null || echo "ℹ️  User might already exist"

# Create test DAG
echo "Creating test DAG..."
cat > $AIRFLOW_HOME/dags/test_dag.py << 'EOF'
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'flywise',
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    'flywise_test',
    default_args=default_args,
    schedule=timedelta(days=1),
    catchup=False
) as dag:
    
    task = BashOperator(
        task_id='test_task',
        bash_command='echo "Flywise DAG working!"'
    )
EOF

echo "✅ Test DAG created"

# Create start script
echo "Creating start script..."
cat > start_airflow.sh << EOF
#!/bin/bash
export AIRFLOW_HOME=$AIRFLOW_HOME
echo "Starting Airflow..."
echo "AIRFLOW_HOME: \$AIRFLOW_HOME"
echo "Access UI at: http://localhost:8080"
echo "Username: admin, Password: admin123"
echo "Press Ctrl+C to stop"

# Start webserver in background
$VENV_AIRFLOW webserver -p 8080 &
WEBSERVER_PID=\$!

# Start scheduler
$VENV_AIRFLOW scheduler &
SCHEDULER_PID=\$!

# Wait for interrupt
trap "echo 'Stopping...'; kill \$WEBSERVER_PID \$SCHEDULER_PID; exit" INT
wait
EOF

chmod +x start_airflow.sh

echo ""
echo "=========================================="
echo "✅ AIRFLOW SETUP COMPLETE!"
echo "=========================================="
echo ""
echo "To start Airflow, run:"
echo "  ./start_airflow.sh"
echo ""
echo "Or manually:"
echo "  export AIRFLOW_HOME=$AIRFLOW_HOME"
echo "  $VENV_AIRFLOW webserver"
echo ""
echo "Access at: http://localhost:8080"
echo "Login: admin / admin123"
echo "=========================================="