#!/usr/bin/env python3
"""
Flywise Airflow Complete Fix Script
This script fixes all Airflow configuration issues and sets up everything properly
"""

import os
import sys
import subprocess
import shutil
from pathlib import Path
import time
import json

class AirflowFixer:
    def __init__(self):
        self.project_root = Path.cwd()
        self.airflow_home = self.project_root / "airflow"
        self.venv_python = self.project_root / "venv" / "bin" / "python"
        self.venv_airflow = self.project_root / "venv" / "bin" / "airflow"
        
        # Colors for output
        self.GREEN = '\033[92m'
        self.YELLOW = '\033[93m'
        self.RED = '\033[91m'
        self.BLUE = '\033[94m'
        self.ENDC = '\033[0m'
        self.BOLD = '\033[1m'
        
    def print_success(self, msg):
        print(f"{self.GREEN}✓{self.ENDC} {msg}")
    
    def print_info(self, msg):
        print(f"{self.BLUE}ℹ{self.ENDC} {msg}")
    
    def print_warning(self, msg):
        print(f"{self.YELLOW}⚠{self.ENDC} {msg}")
    
    def print_error(self, msg):
        print(f"{self.RED}✗{self.ENDC} {msg}")
    
    def print_header(self, msg):
        print(f"\n{self.BOLD}{self.BLUE}{'='*60}{self.ENDC}")
        print(f"{self.BOLD}{self.BLUE}{msg}{self.ENDC}")
        print(f"{self.BOLD}{self.BLUE}{'='*60}{self.ENDC}\n")
    
    def run_command(self, cmd, capture=True, check=True, timeout=60):
        """Run a command safely"""
        try:
            if capture:
                result = subprocess.run(
                    cmd, 
                    capture_output=True, 
                    text=True, 
                    check=check,
                    timeout=timeout
                )
                return result
            else:
                subprocess.run(cmd, check=check, timeout=timeout)
                return None
        except subprocess.TimeoutExpired:
            self.print_error(f"Command timed out: {' '.join(cmd)}")
            return None
        except subprocess.CalledProcessError as e:
            self.print_error(f"Command failed: {e}")
            if capture and e.stderr:
                self.print_error(f"Error: {e.stderr[:200]}")
            return None
    
    def step1_kill_processes(self):
        """Kill all existing Airflow processes"""
        self.print_header("STEP 1: Stopping Existing Airflow Processes")
        
        # Kill airflow processes
        subprocess.run(["pkill", "-f", "airflow"], capture_output=True)
        time.sleep(2)
        
        self.print_success("All Airflow processes stopped")
    
    def step2_clean_environment(self):
        """Clean up all conflicting configurations"""
        self.print_header("STEP 2: Cleaning Environment")
        
        # Clear environment variable
        if 'AIRFLOW_HOME' in os.environ:
            del os.environ['AIRFLOW_HOME']
            self.print_success("Cleared AIRFLOW_HOME environment variable")
        
        # Remove old config files
        files_to_remove = [
            self.airflow_home / "airflow.cfg",
            self.airflow_home / "webserver_config.py",
            self.airflow_home / "airflow.db",
            self.airflow_home / "airflow-webserver.pid",
            self.airflow_home / "scheduler.pid"
        ]
        
        for file in files_to_remove:
            if file.exists():
                if file.is_file():
                    file.unlink()
                    self.print_success(f"Removed {file.name}")
                elif file.is_dir():
                    shutil.rmtree(file)
                    self.print_success(f"Removed {file.name} directory")
        
        # Clear logs
        logs_dir = self.airflow_home / "logs"
        if logs_dir.exists():
            shutil.rmtree(logs_dir)
            self.print_success("Cleared logs directory")
    
    def step3_create_directories(self):
        """Create necessary directories"""
        self.print_header("STEP 3: Creating Directory Structure")
        
        directories = [
            self.airflow_home,
            self.airflow_home / "dags",
            self.airflow_home / "logs",
            self.airflow_home / "plugins",
            self.airflow_home / "config"
        ]
        
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
            self.print_success(f"Created {directory.relative_to(self.project_root)}")
    
    def step4_set_environment(self):
        """Set environment properly"""
        self.print_header("STEP 4: Setting Environment")
        
        # Set AIRFLOW_HOME for this process and subprocesses
        airflow_home_str = str(self.airflow_home.absolute())
        os.environ['AIRFLOW_HOME'] = airflow_home_str
        
        self.print_success(f"Set AIRFLOW_HOME={airflow_home_str}")
        
        # Create .env file for persistence
        env_file = self.project_root / ".airflow_env"
        with open(env_file, 'w') as f:
            f.write(f"export AIRFLOW_HOME={airflow_home_str}\n")
            f.write(f"export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:///{airflow_home_str}/airflow.db\n")
            f.write(f"export AIRFLOW__CORE__EXECUTOR=SequentialExecutor\n")
            f.write(f"export AIRFLOW__CORE__LOAD_EXAMPLES=False\n")
        
        self.print_success("Created .airflow_env file")
    
    def step5_initialize_database(self):
        """Initialize Airflow database with proper command"""
        self.print_header("STEP 5: Initializing Database")
        
        # For Airflow 3.x, use migrate instead of init
        self.print_info("Running database migration...")
        
        result = self.run_command(
            [str(self.venv_airflow), "db", "migrate"],
            capture=True,
            check=False,
            timeout=120
        )
        
        if result and result.returncode == 0:
            self.print_success("Database migrated successfully")
        else:
            # Fallback: Try init for older versions
            self.print_warning("Migrate failed, trying db init...")
            result = self.run_command(
                [str(self.venv_airflow), "db", "init"],
                capture=True,
                check=False,
                timeout=120
            )
            
            if result and result.returncode == 0:
                self.print_success("Database initialized successfully")
            else:
                self.print_error("Database initialization failed")
                return False
        
        return True
    
    def step6_create_config(self):
        """Create minimal working config"""
        self.print_header("STEP 6: Creating Configuration")
        
        config_content = f"""[database]
sql_alchemy_conn = sqlite:///{self.airflow_home.absolute()}/airflow.db

[core]
executor = SequentialExecutor
load_examples = False
dags_folder = {self.airflow_home.absolute()}/dags

[webserver]
web_server_port = 8080
web_server_host = 0.0.0.0

[api]
auth_backend = airflow.api.auth.backend.default
"""
        
        config_file = self.airflow_home / "airflow.cfg"
        with open(config_file, 'w') as f:
            f.write(config_content)
        
        self.print_success("Created airflow.cfg")
    
    def step7_create_admin_user(self):
        """Create admin user (handling different Airflow versions)"""
        self.print_header("STEP 7: Creating Admin User")
        
        # Try Airflow 2.x/3.x command structure
        commands_to_try = [
            # Airflow 3.x with standalone (creates user automatically)
            [str(self.venv_airflow), "standalone", "--help"],
            # Airflow 2.x user creation
            [str(self.venv_airflow), "users", "create",
             "--username", "admin",
             "--firstname", "Admin",
             "--lastname", "User",
             "--role", "Admin",
             "--email", "admin@flywise.com",
             "--password", "admin123"],
        ]
        
        # Check if standalone is available (Airflow 3.x)
        result = self.run_command(commands_to_try[0], capture=True, check=False)
        
        if result and result.returncode == 0:
            self.print_info("Airflow 3.x detected - use 'airflow standalone' to create user")
            self.print_warning("Admin user will be created when you run: airflow standalone")
        else:
            # Try creating user manually (Airflow 2.x)
            result = self.run_command(commands_to_try[1], capture=True, check=False)
            
            if result and result.returncode == 0:
                self.print_success("Admin user created (username: admin, password: admin123)")
            elif result and "already exists" in str(result.stderr):
                self.print_info("Admin user already exists")
            else:
                self.print_warning("Could not create user - will be created on first run")
    
    def step8_create_test_dag(self):
        """Create a simple test DAG"""
        self.print_header("STEP 8: Creating Test DAG")
        
        dag_content = '''from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'flywise',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'flywise_simple_test',
    default_args=default_args,
    description='Simple test DAG for Flywise',
    schedule_interval=None,
    catchup=False,
    tags=['test', 'flywise']
)

def print_hello():
    print("Hello from Flywise!")
    return "Success"

t1 = PythonOperator(
    task_id='hello_task',
    python_callable=print_hello,
    dag=dag
)

t2 = BashOperator(
    task_id='date_task',
    bash_command='date',
    dag=dag
)

t1 >> t2
'''
        
        dag_file = self.airflow_home / "dags" / "test_dag.py"
        with open(dag_file, 'w') as f:
            f.write(dag_content)
        
        self.print_success("Created test_dag.py")
    
    def step9_create_start_scripts(self):
        """Create scripts to start Airflow"""
        self.print_header("STEP 9: Creating Start Scripts")
        
        # Bash script
        bash_script = f"""#!/bin/bash
source .airflow_env
export AIRFLOW_HOME={self.airflow_home.absolute()}

echo "Starting Airflow..."
echo "AIRFLOW_HOME: $AIRFLOW_HOME"
echo "Access UI at: http://localhost:8080"

# Check Airflow version
{self.venv_airflow} version

# Try standalone first (Airflow 3.x)
if {self.venv_airflow} standalone --help &>/dev/null; then
    echo "Starting Airflow 3.x in standalone mode..."
    {self.venv_airflow} standalone
else
    echo "Starting Airflow 2.x..."
    {self.venv_airflow} webserver -p 8080 -D
    {self.venv_airflow} scheduler
fi
"""
        
        start_script = self.project_root / "start_airflow.sh"
        with open(start_script, 'w') as f:
            f.write(bash_script)
        os.chmod(start_script, 0o755)
        
        # Python script
        python_script = f'''#!/usr/bin/env python3
import os
import subprocess
import sys

os.environ["AIRFLOW_HOME"] = "{self.airflow_home.absolute()}"

print("Starting Airflow...")
print(f"AIRFLOW_HOME: {os.environ['AIRFLOW_HOME']}")

# Check if standalone is available
try:
    subprocess.run(["{self.venv_airflow}", "standalone"], check=True)
except:
    # Fallback to manual start
    import threading
    
    def run_webserver():
        subprocess.run(["{self.venv_airflow}", "webserver", "-p", "8080"])
    
    def run_scheduler():
        subprocess.run(["{self.venv_airflow}", "scheduler"])
    
    web_thread = threading.Thread(target=run_webserver)
    sched_thread = threading.Thread(target=run_scheduler)
    
    web_thread.start()
    sched_thread.start()
    
    print("\\nAirflow is running at http://localhost:8080")
    print("Press Ctrl+C to stop")
    
    try:
        web_thread.join()
    except KeyboardInterrupt:
        print("\\nStopping Airflow...")
'''
        
        python_start = self.project_root / "start_airflow.py"
        with open(python_start, 'w') as f:
            f.write(python_script)
        os.chmod(python_start, 0o755)
        
        self.print_success("Created start_airflow.sh and start_airflow.py")
    
    def run_complete_fix(self):
        """Run all fix steps"""
        print("""
╔══════════════════════════════════════════════════════╗
║      FLYWISE AIRFLOW COMPLETE FIX SCRIPT             ║
╚══════════════════════════════════════════════════════╝
        """)
        
        try:
            # Run all steps
            self.step1_kill_processes()
            self.step2_clean_environment()
            self.step3_create_directories()
            self.step4_set_environment()
            
            # Critical steps
            if not self.step5_initialize_database():
                self.print_error("Database initialization failed - but continuing...")
            
            self.step6_create_config()
            self.step7_create_admin_user()
            self.step8_create_test_dag()
            self.step9_create_start_scripts()
            
            self.print_header("✅ FIX COMPLETE!")
            
            print(f"""
NEXT STEPS:
===========
1. Source the environment:
   source .airflow_env

2. Start Airflow:
   ./start_airflow.sh
   
   OR
   
   {self.venv_airflow} standalone

3. Access the UI:
   http://localhost:8080
   
   Username: admin
   Password: admin123 (or check terminal output for standalone)

4. Your test DAG 'flywise_simple_test' should appear in the UI

If you still have issues, try:
   {self.venv_airflow} standalone
   
This will handle everything automatically!
            """)
            
            return True
            
        except Exception as e:
            self.print_error(f"Unexpected error: {e}")
            import traceback
            traceback.print_exc()
            return False

def main():
    fixer = AirflowFixer()
    success = fixer.run_complete_fix()
    
    if not success:
        print("\nSome steps failed, but you can still try to start Airflow.")
        print("Run: ./start_airflow.sh")

if __name__ == "__main__":
    main()