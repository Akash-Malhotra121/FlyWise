#!/usr/bin/env python3
"""
Script to set up Snowflake database for Flywise
"""

import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def setup_snowflake():
    print("Setting up Snowflake database...")
    print("Please run the SQL scripts in database/schemas/ in your Snowflake console")
    print("Or use SnowSQL CLI with the following command:")
    print("snowsql -f database/schemas/create_database.sql")

if __name__ == "__main__":
    setup_snowflake()
