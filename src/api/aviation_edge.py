"""
Aviation Edge API integration for real-time flight data
"""

import os
import logging
import requests
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
import time
from requests.adapters import HTTPAdapter
from requests.packages.urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


class AviationEdgeAPI:
    """Handles all interactions with Aviation Edge API"""
    
    def __init__(self):
        """Initialize API client with key and endpoints"""
        self.api_key = os.environ.get('AVIATION_EDGE_API_KEY')
        if not self.api_key:
            raise ValueError("AVIATION_EDGE_API_KEY environment variable not set")
        
        self.base_url = "https://aviation-edge.com/v2/public"
        
        # Configure session with retry logic
        self.session = requests.Session()
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
    
    def get_flight_status(self, flight_iata: str) -> Dict[str, Any]:
        """Get real-time flight status"""
        params = {'key': self.api_key, 'flightIata': flight_iata}
        
        try:
            response = self.session.get(
                f"{self.base_url}/flights", 
                params=params, 
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logger.error(f"API request failed: {str(e)}")
            raise
