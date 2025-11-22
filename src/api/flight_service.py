"""
Flight data service with mock data for testing
Will integrate with real Aviation Edge API when configured
"""

import os
import random
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
import logging

logger = logging.getLogger(__name__)

class FlightService:
    """Service to get flight data (mock or real)"""
    
    def __init__(self):
        self.use_mock = os.environ.get('USE_MOCK_DATA', 'true').lower() == 'true'
        self.api_key = os.environ.get('AVIATION_EDGE_API_KEY')
        
        # Mock flight database
        self.mock_flights = [
            {'iata': 'AA123', 'route': 'JFK-LAX', 'airline': 'American'},
            {'iata': 'UA456', 'route': 'ORD-SFO', 'airline': 'United'},
            {'iata': 'DL789', 'route': 'ATL-BOS', 'airline': 'Delta'},
            {'iata': 'SW012', 'route': 'DEN-SEA', 'airline': 'Southwest'},
            {'iata': 'B6345', 'route': 'JFK-MCO', 'airline': 'JetBlue'},
            {'iata': 'AS678', 'route': 'SEA-LAX', 'airline': 'Alaska'},
            {'iata': 'NK901', 'route': 'FLL-LAS', 'airline': 'Spirit'},
            {'iata': 'F9234', 'route': 'DEN-PHX', 'airline': 'Frontier'},
        ]
    
    def get_flight_status(
        self, 
        flight_iata: str,
        departure_iata: str = None,
        arrival_iata: str = None,
        scheduled_departure: datetime = None
    ) -> Dict[str, Any]:
        """Get flight status (mock or real)"""
        
        if self.use_mock or not self.api_key:
            return self._get_mock_flight_status(flight_iata, departure_iata, arrival_iata)
        else:
            return self._get_real_flight_status(flight_iata)
    
    def _get_mock_flight_status(
        self, 
        flight_iata: str,
        departure_iata: str = None,
        arrival_iata: str = None
    ) -> Dict[str, Any]:
        """Generate mock flight status"""
        
        # Simulate different scenarios
        scenario = random.choice(['on_time', 'on_time', 'on_time', 'delayed', 'cancelled'])
        
        now = datetime.now()
        scheduled_dep = now + timedelta(hours=random.randint(1, 8))
        
        if scenario == 'on_time':
            status = 'ON_TIME'
            delay_minutes = 0
            actual_dep = scheduled_dep
            estimated_dep = scheduled_dep
        elif scenario == 'delayed':
            delay_minutes = random.randint(15, 120)
            status = 'DELAYED'
            actual_dep = None
            estimated_dep = scheduled_dep + timedelta(minutes=delay_minutes)
        else:  # cancelled
            status = 'CANCELLED'
            delay_minutes = 0
            actual_dep = None
            estimated_dep = None
        
        return {
            'flight_iata': flight_iata,
            'flight_icao': flight_iata.replace('AA', 'AAL').replace('UA', 'UAL'),
            'departure_iata': departure_iata or 'JFK',
            'arrival_iata': arrival_iata or 'LAX',
            'airline_iata': flight_iata[:2],
            'scheduled_departure': scheduled_dep.isoformat(),
            'actual_departure': actual_dep.isoformat() if actual_dep else None,
            'estimated_departure': estimated_dep.isoformat() if estimated_dep else None,
            'delay_minutes': delay_minutes,
            'status': status,
            'gate': f"{random.choice(['A', 'B', 'C', 'D'])}{random.randint(1, 30)}",
            'terminal': str(random.randint(1, 5)),
            'is_mock': True
        }
    
    def _get_real_flight_status(self, flight_iata: str) -> Dict[str, Any]:
        """Get real flight status from Aviation Edge API"""
        # This would contain the actual API call
        # For now, return mock data
        logger.info(f"Real API call would be made for {flight_iata}")
        return self._get_mock_flight_status(flight_iata)
    
    def search_alternative_flights(
        self,
        departure_iata: str,
        arrival_iata: str,
        departure_date: datetime
    ) -> List[Dict[str, Any]]:
        """Search for alternative flights"""
        
        alternatives = []
        
        # Generate mock alternatives
        airlines = ['AA', 'UA', 'DL', 'SW', 'B6', 'AS', 'NK', 'F9']
        
        for i in range(random.randint(3, 7)):
            dep_time = departure_date + timedelta(hours=random.randint(1, 12))
            
            alternatives.append({
                'flight_iata': f"{random.choice(airlines)}{random.randint(100, 999)}",
                'departure_iata': departure_iata,
                'arrival_iata': arrival_iata,
                'scheduled_departure': dep_time.isoformat(),
                'scheduled_arrival': (dep_time + timedelta(hours=random.randint(2, 6))).isoformat(),
                'price_estimate': random.randint(150, 800),
                'available_seats': random.randint(1, 50),
                'airline': random.choice(['American', 'United', 'Delta', 'Southwest'])
            })
        
        return sorted(alternatives, key=lambda x: x['scheduled_departure'])
    
    def get_route_stats(self, departure_iata: str, arrival_iata: str) -> Dict[str, Any]:
        """Get route statistics"""
        return {
            'route': f"{departure_iata}-{arrival_iata}",
            'average_delay': random.randint(5, 30),
            'on_time_percentage': random.randint(65, 95),
            'cancellation_rate': random.randint(1, 5),
            'best_time_to_fly': random.choice(['Morning', 'Afternoon', 'Evening']),
            'busiest_day': random.choice(['Monday', 'Friday', 'Sunday']),
            'alternative_transport': {
                'driving_hours': random.randint(2, 20),
                'driving_feasible': random.choice([True, False]),
                'train_available': random.choice([True, False])
            }
        }
