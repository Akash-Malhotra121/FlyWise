"""
Core flight monitoring service
"""

import logging
from datetime import datetime, timedelta
from typing import List, Dict, Any
import time
import threading

from src.data.database import DatabaseManager
from src.api.flight_service import FlightService
from src.notifications.email_service import EmailService

logger = logging.getLogger(__name__)

class FlightMonitor:
    """Monitors flights and triggers notifications"""
    
    def __init__(self):
        self.db = DatabaseManager()
        self.flight_service = FlightService()
        self.email_service = EmailService()
        self.monitoring_active = False
        self.monitor_thread = None
    
    def start_monitoring(self):
        """Start the monitoring service"""
        if self.monitoring_active:
            logger.info("Monitoring already active")
            return
        
        self.monitoring_active = True
        self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self.monitor_thread.start()
        logger.info("Flight monitoring started")
    
    def stop_monitoring(self):
        """Stop the monitoring service"""
        self.monitoring_active = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
        logger.info("Flight monitoring stopped")
    
    def _monitor_loop(self):
        """Main monitoring loop"""
        while self.monitoring_active:
            try:
                self.check_all_flights()
                time.sleep(60)  # Check every minute (in production, this would be 15 minutes)
            except Exception as e:
                logger.error(f"Error in monitoring loop: {e}")
                time.sleep(10)
    
    def check_all_flights(self):
        """Check status of all monitored flights"""
        active_flights = self.db.get_active_flights()
        logger.info(f"Checking {len(active_flights)} active flights")
        
        for flight in active_flights:
            try:
                self.check_single_flight(flight)
            except Exception as e:
                logger.error(f"Error checking flight {flight.get('flight_iata')}: {e}")
    
    def check_single_flight(self, flight: Dict[str, Any]):
        """Check status of a single flight"""
        flight_iata = flight['flight_iata']
        
        # Get current status
        status_data = self.flight_service.get_flight_status(
            flight_iata=flight_iata,
            departure_iata=flight['departure_iata'],
            arrival_iata=flight['arrival_iata']
        )
        
        # Update database
        self.db.update_flight_status(
            flight_iata=flight_iata,
            status=status_data['status'],
            delay_minutes=status_data.get('delay_minutes', 0),
            actual_departure=status_data.get('actual_departure'),
            estimated_departure=status_data.get('estimated_departure'),
            raw_data=status_data
        )
        
        # Check if notification needed
        delay_minutes = status_data.get('delay_minutes', 0)
        delay_threshold = flight.get('delay_threshold', 40)
        
        if status_data['status'] == 'CANCELLED':
            self._send_cancellation_notification(flight, status_data)
        elif delay_minutes > delay_threshold:
            self._send_delay_notification(flight, status_data, delay_minutes)
    
    def _send_delay_notification(
        self, 
        flight: Dict[str, Any], 
        status_data: Dict[str, Any],
        delay_minutes: int
    ):
        """Send delay notification"""
        subject = f"Flight {flight['flight_iata']} Delayed"
        
        message = f"""
        Your flight {flight['flight_iata']} from {flight['departure_iata']} 
        to {flight['arrival_iata']} is delayed by {delay_minutes} minutes.
        
        New estimated departure: {status_data.get('estimated_departure', 'TBD')}
        
        Login to Flywise to explore alternatives: http://localhost:8501
        """
        
        # Send email
        self.email_service.send_notification(
            to_email=flight['email'],
            subject=subject,
            message=message
        )
        
        # Record notification
        self.db.add_notification(
            user_id=flight['user_id'],
            flight_iata=flight['flight_iata'],
            notification_type='DELAY',
            message=message
        )
        
        logger.info(f"Delay notification sent for {flight['flight_iata']}")
    
    def _send_cancellation_notification(
        self, 
        flight: Dict[str, Any], 
        status_data: Dict[str, Any]
    ):
        """Send cancellation notification"""
        subject = f"Flight {flight['flight_iata']} Cancelled"
        
        message = f"""
        Your flight {flight['flight_iata']} from {flight['departure_iata']} 
        to {flight['arrival_iata']} has been cancelled.
        
        Login to Flywise to find alternatives: http://localhost:8501
        """
        
        # Send email
        self.email_service.send_notification(
            to_email=flight['email'],
            subject=subject,
            message=message
        )
        
        # Record notification
        self.db.add_notification(
            user_id=flight['user_id'],
            flight_iata=flight['flight_iata'],
            notification_type='CANCELLATION',
            message=message
        )
        
        logger.info(f"Cancellation notification sent for {flight['flight_iata']}")


