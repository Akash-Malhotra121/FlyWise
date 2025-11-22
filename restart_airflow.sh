#!/bin/bash

# =============================================
# Airflow Force Restart Script
# Completely stops, cleans, and restarts Airflow
# =============================================

echo "🔴 AIRFLOW FORCE RESTART SCRIPT"
echo "================================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Set AIRFLOW_HOME
export AIRFLOW_HOME=/Users/akashmalhotra/flywise/airflow

echo -e "\n${YELLOW}Step 1: Force killing all Airflow processes${NC}"
# Kill all airflow related processes
pkill -9 -f airflow
pkill -9 -f gunicorn
pkill -9 -f "airflow webserver"
pkill -9 -f "airflow scheduler"
pkill -9 -f "airflow-webserver"
pkill -9 -f "dag-processor"
sleep 2
echo -e "${GREEN}✓ All Airflow processes killed${NC}"

echo -e "\n${YELLOW}Step 2: Removing PID files${NC}"
# Remove PID files
rm -f $AIRFLOW_HOME/airflow-webserver.pid
rm -f $AIRFLOW_HOME/webserver.pid
rm -f $AIRFLOW_HOME/scheduler.pid
rm -f $AIRFLOW_HOME/airflow-scheduler.pid
rm -f $AIRFLOW_HOME/airflow-webserver-monitor.pid
echo -e "${GREEN}✓ PID files removed${NC}"

echo -e "\n${YELLOW}Step 3: Clearing cache and logs${NC}"
# Clear Python cache
find $AIRFLOW_HOME -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null
find $AIRFLOW_HOME -name "*.pyc" -delete 2>/dev/null

# Clear DAG processor cache
rm -rf $AIRFLOW_HOME/dags/__pycache__
rm -rf $AIRFLOW_HOME/.airflow_db_lock 2>/dev/null

# Clear logs (optional - comment out if you want to keep logs)
read -p "Clear logs? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]
then
    rm -rf $AIRFLOW_HOME/logs/*
    echo -e "${GREEN}✓ Logs cleared${NC}"
else
    echo "Logs kept"
fi
echo -e "${GREEN}✓ Cache cleared${NC}"

echo -e "\n${YELLOW}Step 4: Resetting DAG runs (optional)${NC}"
read -p "Reset all DAG runs? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]
then
    # This will clear DAG run history
    sqlite3 $AIRFLOW_HOME/airflow.db "DELETE FROM dag_run;"
    sqlite3 $AIRFLOW_HOME/airflow.db "DELETE FROM task_instance;"
    echo -e "${GREEN}✓ DAG runs reset${NC}"
else
    echo "DAG runs kept"
fi

echo -e "\n${YELLOW}Step 5: Reserializing DAGs${NC}"
# Force DAGs to be reparsed
rm -f $AIRFLOW_HOME/dags/*.pyc
touch $AIRFLOW_HOME/dags/*.py  # Update modification time
echo -e "${GREEN}✓ DAGs marked for reparse${NC}"

echo -e "\n${YELLOW}Step 6: Checking database${NC}"
# Check if database is accessible
if [ -f "$AIRFLOW_HOME/airflow.db" ]; then
    echo -e "${GREEN}✓ Database found${NC}"
    # Optional: Run database cleanup
    sqlite3 $AIRFLOW_HOME/airflow.db "VACUUM;"
    echo -e "${GREEN}✓ Database optimized${NC}"
else
    echo -e "${RED}✗ Database not found - will need to reinitialize${NC}"
fi

echo -e "\n${YELLOW}Step 7: Starting Airflow${NC}"
echo "Choose start method:"
echo "1) Standalone (recommended for Airflow 3.x)"
echo "2) Separate webserver and scheduler"
echo "3) Skip restart"
read -p "Choice (1-3): " choice

case $choice in
    1)
        echo -e "\n${GREEN}Starting Airflow in standalone mode...${NC}"
        echo "Access UI at: http://localhost:8080"
        echo "Username: admin"
        echo "Watch for the password in the output below!"
        echo "================================"
        /Users/akashmalhotra/flywise/venv/bin/airflow standalone
        ;;
    2)
        echo -e "\n${GREEN}Starting webserver and scheduler separately...${NC}"
        # Start webserver in background
        /Users/akashmalhotra/flywise/venv/bin/airflow webserver -p 8080 -D
        echo "Webserver starting..."
        sleep 5
        
        # Start scheduler
        echo "Starting scheduler..."
        /Users/akashmalhotra/flywise/venv/bin/airflow scheduler -D
        
        echo -e "${GREEN}✓ Airflow started${NC}"
        echo "Access UI at: http://localhost:8080"
        echo "Username: admin, Password: admin123"
        
        # Show running processes
        echo -e "\n${GREEN}Running Airflow processes:${NC}"
        ps aux | grep airflow | grep -v grep
        ;;
    3)
        echo "Restart skipped. Run manually when ready."
        ;;
    *)
        echo "Invalid choice"
        ;;
esac

echo -e "\n${GREEN}================================${NC}"
echo -e "${GREEN}FORCE RESTART COMPLETE${NC}"
echo -e "${GREEN}================================${NC}"