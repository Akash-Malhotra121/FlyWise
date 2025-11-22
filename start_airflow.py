#!/usr/bin/env python3
import os
import subprocess
import sys

os.environ["AIRFLOW_HOME"] = "/Users/akashmalhotra/flywise/airflow"

print("Starting Airflow...")
print(f"AIRFLOW_HOME: /Users/akashmalhotra/flywise/airflow")

# Check if standalone is available
try:
    subprocess.run(["/Users/akashmalhotra/flywise/venv/bin/airflow", "standalone"], check=True)
except:
    # Fallback to manual start
    import threading
    
    def run_webserver():
        subprocess.run(["/Users/akashmalhotra/flywise/venv/bin/airflow", "webserver", "-p", "8080"])
    
    def run_scheduler():
        subprocess.run(["/Users/akashmalhotra/flywise/venv/bin/airflow", "scheduler"])
    
    web_thread = threading.Thread(target=run_webserver)
    sched_thread = threading.Thread(target=run_scheduler)
    
    web_thread.start()
    sched_thread.start()
    
    print("\nAirflow is running at http://localhost:8080")
    print("Press Ctrl+C to stop")
    
    try:
        web_thread.join()
    except KeyboardInterrupt:
        print("\nStopping Airflow...")
