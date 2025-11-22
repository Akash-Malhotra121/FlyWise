#!/usr/bin/env python3
"""
Fixed Airflow Setup Script for Flywise - Works with Python 3.12+
"""

import os
import sys
import subprocess
import json
from pathlib import Path
from datetime import datetime

# Colors for terminal output
class Colors:
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    BLUE = '\033[94m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'

def print_success(msg): print(f"{Colors.GREEN}✓{Colors.ENDC} {msg}")
def print_info(msg): print(f"{Colors.BLUE}ℹ{Colors.ENDC} {msg}")
def print_warning(msg): print(f"{Colors.YELLOW}⚠{Colors.ENDC} {msg}")
def print_error(msg): print(f"{Colors.RED}✗{Colors.ENDC} {msg}")
def print_header(msg):
    print(f"\n{Colors.BOLD}{Colors.BLUE}{'='*60}{Colors.ENDC}")
    print(f"{Colors.BOLD}{Colors.BLUE}{msg}{Colors.ENDC}")
    print(f"{Colors.BOLD}{Colors.BLUE}{'='*60}{Colors.ENDC}\n")

class AirflowSetup:
    def __init__(self):
        self.project_root = Path.cwd()
        self.airflow_home = self.project_root / "airflow"
        os.environ['AIRFLOW_HOME'] = str(self.airflow_home)
    
    def check_prerequisites(self):
        """Check if required tools are installed"""
        print_header("Checking Prerequisites")
        
        # Check Python version
        python_version = f"{sys.version_info.major}.{sys.version_info.minor}"
        print_info(f"Python version: {python_version}")
        
        # Airflow 3.x supports Python 3.9-3.13
        if sys.version_info.major == 3 and sys.version_info.minor >= 9:
            print_success(f"Python {python_version} is compatible with Airflow 3.x")
        else:
            print_warning(f"Python {python_version} may have compatibility issues")
        
        # Check if in virtual environment
        if hasattr(sys, 'real_prefix') or (hasattr(sys, 'base_prefix') and sys.base_prefix != sys.prefix):
            print_success("Running in virtual environment")
        else:
            print_warning("Not in virtual environment - recommended to use venv")
        
        return True
    
    def install_airflow(self):
        """Install Apache Airflow with proper version for Python 3.12+"""
        print_header("Installing Apache Airflow")
        
        # First, upgrade pip and essential tools
        print_info("Upgrading pip and setuptools...")
        try:
            subprocess.run([sys.executable, "-m", "pip", "install", "--upgrade", "pip", "setuptools", "wheel"], 
                         check=True, capture_output=True)
            print_success("Pip and setuptools upgraded")
        except:
            print_warning("Failed to upgrade pip")
        
        # For Python 3.12+, we need Airflow 3.x
        # Install step by step to handle dependencies better
        packages = [
            ("apache-airflow==3.1.3", "Apache Airflow 3.1.3"),
            ("apache-airflow-providers-common-compat", "Common compatibility provider"),
            ("apache-airflow-providers-snowflake", "Snowflake provider"),
            ("snowflake-connector-python", "Snowflake connector"),
            ("schedule", "Schedule library (for backup scheduler)")
        ]
        
        for package, description in packages:
            print_info(f"Installing {description}...")
            try:
                # Use --no-cache-dir to avoid cache issues
                result = subprocess.run(
                    [sys.executable, "-m", "pip", "install", "--no-cache-dir", package], 
                    capture_output=True, 
                    text=True,
                    timeout=300  # 5 minute timeout
                )
                
                if result.returncode == 0:
                    print_success(f"Installed {description}")
                else:
                    print_warning(f"Issue installing {description}")
                    print_info(f"Error: {result.stderr[:200]}")  # Show first 200 chars of error
                    
            except subprocess.TimeoutExpired:
                print_error(f"Timeout installing {description}")
            except Exception as e:
                print_warning(f"Failed to install {description}: {e}")
        
        # Check if Airflow was installed
        try:
            result = subprocess.run([sys.executable, "-c", "import airflow; print(airflow.__version__)"], 
                                  capture_output=True, text=True)
            if result.returncode == 0:
                print_success(f"Airflow installed successfully! Version: {result.stdout.strip()}")
                return True
            else:
                print_error("Airflow installation verification failed")
                return False
        except:
            print_error("Could not verify Airflow installation")
            return False
    
    def create_airflow_directories(self):
        """Create necessary Airflow directories"""
        print_header("Creating Airflow Directories")
        
        directories = [
            self.airflow_home,
            self.airflow_home / "dags",
            self.airflow_home / "logs",
            self.airflow_home / "plugins",
            self.airflow_home / "config"
        ]
        
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
            print_success(f"Created {directory}")
    
    def initialize_database(self):
        """Initialize Airflow database"""
        print_header("Initializing Airflow Database")
        
        try:
            # Set environment variable
            env = os.environ.copy()
            env['AIRFLOW_HOME'] = str(self.airflow_home)
            
            # Initialize the database
            print_info("Running airflow db init...")
            result = subprocess.run(["airflow", "db", "init"], 
                                  env=env, 
                                  capture_output=True, 
                                  text=True,
                                  timeout=120)
            
            if result.returncode == 0:
                print_success("Database initialized")
            else:
                print_error(f"Database init failed: {result.stderr[:200]}")
                return False
            
            # Create admin user
            print_info("Creating admin user...")
            result = subprocess.run([
                "airflow", "users", "create",
                "--username", "admin",
                "--firstname", "Admin",
                "--lastname", "User",
                "--role", "Admin",
                "--email", "admin@flywise.com",
                "--password", "admin123"
            ], env=env, capture_output=True, text=True)
            
            if result.returncode == 0:
                print_success("Admin user created (username: admin, password: admin123)")
            else:
                if "already exists" in result.stderr:
                    print_info("Admin user already exists")
                else:
                    print_warning("Failed to create admin user")
            
            return True
            
        except subprocess.TimeoutExpired:
            print_error("Database initialization timed out")
            return False
        except Exception as e:
            print_error(f"Failed to initialize database: {e}")
            return False
    
    def create_simple_dag(self):
        """Create a simple test DAG"""
        print_header("Creating Test DAG")
        
        dag_content = '''from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'flywise',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'flywise_test_dag',
    default_args=default_args,
    description='Test DAG for Flywise',
    schedule_interval=timedelta(hours=1),
    catchup=False,
)

def print_hello():
    """Test function"""
    print("Hello from Flywise DAG!")
    return "Success"

hello_task = PythonOperator(
    task_id='hello_task',
    python_callable=print_hello,
    dag=dag,
)

bash_task = BashOperator(
    task_id='bash_task',
    bash_command='echo "Flywise DAG is working!"',
    dag=dag,
)

hello_task >> bash_task
'''
        
        dag_file = self.airflow_home / "dags" / "test_dag.py"
        dag_file.write_text(dag_content)
        print_success("Created test DAG")
    
    def create_start_scripts(self):
        """Create scripts to start Airflow"""
        print_header("Creating Start Scripts")
        
        # Python start script
        python_script = f'''#!/usr/bin/env python3
import os
import subprocess
import sys
from pathlib import Path

# Set AIRFLOW_HOME
os.environ["AIRFLOW_HOME"] = "{self.airflow_home}"

print("Starting Airflow...")
print(f"AIRFLOW_HOME: {os.environ['AIRFLOW_HOME']}")
print("Access UI at: http://localhost:8080")
print("Username: admin, Password: admin123")
print("Press Ctrl+C to stop")

try:
    # Start webserver in a subprocess
    webserver = subprocess.Popen(["airflow", "webserver", "--port", "8080"])
    
    # Start scheduler in main process (so Ctrl+C works)
    scheduler = subprocess.Popen(["airflow", "scheduler"])
    
    # Wait for scheduler to finish
    scheduler.wait()
    
except KeyboardInterrupt:
    print("\\nStopping Airflow...")
    webserver.terminate()
    scheduler.terminate()
    print("Airflow stopped")
'''
        
        script_path = self.project_root / "start_airflow.py"
        script_path.write_text(python_script)
        print_success("Created start_airflow.py")
        
        # Make executable on Unix
        if os.name != 'nt':
            os.chmod(script_path, 0o755)
    
    def create_alternative_scheduler(self):
        """Create alternative scheduler in case Airflow doesn't work"""
        print_header("Creating Alternative Scheduler")
        
        scheduler_content = '''#!/usr/bin/env python3
"""
Alternative Scheduler for Flywise (No Airflow Required)
Use this if Airflow installation fails
"""

import schedule
import time
from datetime import datetime
import sys
from pathlib import Path

# Add project to path
sys.path.insert(0, str(Path(__file__).parent))

def monitor_flights():
    """Monitor flights task"""
    print(f"[{datetime.now()}] Monitoring flights...")
    try:
        from src.monitoring.flight_monitor import FlightMonitor
        monitor = FlightMonitor()
        monitor.check_all_flights()
        print("✅ Flight monitoring complete")
    except Exception as e:
        print(f"❌ Error: {e}")

def update_analytics():
    """Update analytics task"""
    print(f"[{datetime.now()}] Updating analytics...")
    try:
        from src.data.database import DatabaseManager
        db = DatabaseManager()
        stats = db.get_dashboard_stats()
        print(f"✅ Analytics updated: {stats}")
    except Exception as e:
        print(f"❌ Error: {e}")

print("🚀 Flywise Scheduler Started (Airflow Alternative)")
print("Tasks:")
print("  - Flight monitoring: Every 15 minutes")
print("  - Analytics: Every 2 hours")
print("Press Ctrl+C to stop\\n")

# Schedule tasks
schedule.every(15).minutes.do(monitor_flights)
schedule.every(2).hours.do(update_analytics)

# Run once immediately
monitor_flights()

# Keep running
while True:
    try:
        schedule.run_pending()
        time.sleep(60)
    except KeyboardInterrupt:
        print("\\nScheduler stopped")
        break
'''
        
        scheduler_path = self.project_root / "simple_scheduler.py"
        scheduler_path.write_text(scheduler_content)
        print_success("Created simple_scheduler.py (backup option)")
        
        if os.name != 'nt':
            os.chmod(scheduler_path, 0o755)
    
    def run_setup(self):
        """Run complete setup process"""
        print("""
╔══════════════════════════════════════════════════════╗
║        FLYWISE AIRFLOW SETUP (FIXED)                 ║
║           For Python 3.12+ Support                   ║
╚══════════════════════════════════════════════════════╝
        """)
        
        if not self.check_prerequisites():
            print_error("Prerequisites check failed")
            return False
        
        # Create directories
        self.create_airflow_directories()
        
        # Install Airflow
        print("\nOptions:")
        print("1. Install Airflow 3.x (for Python 3.12+)")
        print("2. Skip Airflow, use simple scheduler")
        choice = input("\nYour choice (1-2): ").strip()
        
        if choice == "1":
            if self.install_airflow():
                # Initialize database
                if self.initialize_database():
                    # Create test DAG
                    self.create_simple_dag()
                    
                    # Create start scripts
                    self.create_start_scripts()
                    
                    print_header("✅ AIRFLOW SETUP COMPLETE!")
                    print("""
To start Airflow:
1. Run: python start_airflow.py
2. Open: http://localhost:8080
3. Login: admin / admin123

Your test DAG 'flywise_test_dag' should appear in the UI.
                    """)
                else:
                    print_error("Database initialization failed")
                    print_info("Try the simple scheduler instead: python simple_scheduler.py")
            else:
                print_error("Airflow installation failed")
                print_info("Creating alternative scheduler...")
                self.create_alternative_scheduler()
                print_success("Use: python simple_scheduler.py")
        
        elif choice == "2":
            self.create_alternative_scheduler()
            print_success("Simple scheduler created!")
            print("Run: python simple_scheduler.py")
        
        return True

def main():
    setup = AirflowSetup()
    setup.run_setup()

if __name__ == "__main__":
    main()