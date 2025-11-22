#!/usr/bin/env python3
"""
Flywise Setup and Run Script
This script sets up the backend modules and launches the application
"""

import os
import sys
import subprocess
from pathlib import Path
import time

def setup_backend_files():
    """Create the backend Python files in the project"""
    
    print("📦 Setting up backend modules...")
    
    # Make sure we're in the flywise directory
    if not Path("src").exists():
        print("❌ Error: Please run this script from the flywise project directory")
        sys.exit(1)
    
    # Create necessary __init__.py files
    init_files = [
        "src/__init__.py",
        "src/api/__init__.py",
        "src/data/__init__.py",
        "src/notifications/__init__.py",
        "src/monitoring/__init__.py"
    ]
    
    for init_file in init_files:
        Path(init_file).parent.mkdir(parents=True, exist_ok=True)
        Path(init_file).touch()
    
    print("✅ Backend structure ready")

def create_env_template():
    """Create or update .env file with mock settings"""
    
    env_path = Path(".env")
    
    if not env_path.exists():
        print("📝 Creating .env file with default settings...")
        
        env_content = """# Flywise Configuration

# Database (using SQLite for local development)
DATABASE_URL=sqlite:///flywise.db

# Mock Data Mode (set to 'false' when you have real API keys)
USE_MOCK_DATA=true

# Aviation Edge API (get key from aviation-edge.com)
AVIATION_EDGE_API_KEY=your_api_key_here

# Email Configuration (optional for testing)
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=
SMTP_PASSWORD=
FROM_EMAIL=notifications@flywise.local

# Application Settings
APP_URL=http://localhost:8501
DEBUG=True
LOG_LEVEL=INFO
"""
        
        env_path.write_text(env_content)
        print("✅ .env file created")
    else:
        print("ℹ️ .env file already exists")

def install_dependencies():
    """Install required Python packages"""
    
    print("📚 Installing dependencies...")
    
    # Core packages needed
    packages = [
        "streamlit",
        "pandas",
        "plotly",
        "python-dotenv",
        "requests"
    ]
    
    try:
        subprocess.run([sys.executable, "-m", "pip", "install"] + packages, check=True)
        print("✅ Dependencies installed")
    except subprocess.CalledProcessError:
        print("⚠️ Some packages failed to install, but continuing...")

def test_imports():
    """Test if all modules can be imported"""
    
    print("🧪 Testing imports...")
    
    try:
        # Add current directory to path
        sys.path.insert(0, str(Path.cwd()))
        
        # Test imports
        from src.data.database import DatabaseManager
        from src.api.flight_service import FlightService
        from src.monitoring.flight_monitor import FlightMonitor
        from src.notifications.email_service import EmailService
        
        print("✅ All modules imported successfully")
        
        # Initialize database
        print("🗄️ Initializing database...")
        db = DatabaseManager()
        print("✅ Database ready")
        
        return True
        
    except ImportError as e:
        print(f"❌ Import error: {e}")
        print("\nPlease make sure you've copied all the backend files from the artifacts:")
        print("1. src/data/database.py")
        print("2. src/api/flight_service.py")
        print("3. src/monitoring/flight_monitor.py")
        print("4. src/notifications/email_service.py")
        return False
    except Exception as e:
        print(f"❌ Error: {e}")
        return False

def launch_streamlit():
    """Launch the Streamlit application"""
    
    print("\n🚀 Launching Flywise...")
    print("-" * 50)
    print("📍 URL: http://localhost:8501")
    print("📍 Network URL will be displayed by Streamlit")
    print("📍 Press Ctrl+C to stop the server")
    print("-" * 50)
    
    # Check if streamlit app exists
    app_path = Path("streamlit/app.py")
    if not app_path.exists():
        print("❌ streamlit/app.py not found!")
        print("Please make sure you've copied the Streamlit app from the artifacts")
        return
    
    try:
        # Launch Streamlit
        subprocess.run([sys.executable, "-m", "streamlit", "run", str(app_path)])
    except KeyboardInterrupt:
        print("\n\n👋 Shutting down Flywise...")
    except Exception as e:
        print(f"❌ Error launching Streamlit: {e}")

def main():
    """Main setup and run function"""
    
    print("""
╔══════════════════════════════════════════════════════╗
║                   FLYWISE LAUNCHER                   ║
║         Intelligent Flight Monitoring System         ║
╚══════════════════════════════════════════════════════╝
    """)
    
    # Step 1: Setup backend
    setup_backend_files()
    
    # Step 2: Create .env
    create_env_template()
    
    # Step 3: Install dependencies
    response = input("\n📦 Install/update dependencies? (y/n): ").lower()
    if response == 'y':
        install_dependencies()
    
    # Step 4: Test imports
    print()
    if not test_imports():
        print("\n⚠️ Setup incomplete. Please copy the missing files and try again.")
        sys.exit(1)
    
    # Step 5: Launch application
    print("\n" + "="*50)
    print("✅ Setup complete! Ready to launch.")
    print("="*50)
    
    response = input("\n🚀 Launch Flywise now? (y/n): ").lower()
    if response == 'y':
        launch_streamlit()
    else:
        print("\nTo launch manually, run:")
        print("  streamlit run streamlit/app.py")

if __name__ == "__main__":
    main()


# ===== QUICK COPY INSTRUCTIONS =====
"""
To set up the complete working system:

1. Save these files in your flywise directory:

   a) Save the FIRST artifact as:
      - src/data/database.py
      - src/api/flight_service.py  
      - src/monitoring/flight_monitor.py
      - src/notifications/email_service.py

   b) Save the SECOND artifact as:
      - streamlit/app.py

   c) Save THIS file as:
      - run_flywise.py

2. From the flywise directory, run:
   python run_flywise.py

3. The script will:
   - Set up the backend
   - Create .env file
   - Install dependencies (optional)
   - Test everything works
   - Launch the application

That's it! Your Flywise application will be running at http://localhost:8501
"""