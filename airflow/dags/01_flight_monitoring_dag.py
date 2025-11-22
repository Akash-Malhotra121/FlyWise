"""
Flight Monitoring DAG with Aviation Edge API
Real-time monitoring of actual flight data
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
import requests
import json
import logging
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv('/Users/akashmalhotra/flywise/.env')

# Configure logging
logger = logging.getLogger(__name__)

# Default arguments
default_args = {
    'owner': 'flywise',
    'depends_on_past': False,
    'start_date': datetime(2024, 11, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'email': Variable.get("alert_email", default_var="admin@flywise.com")
}

# Aviation Edge API configuration
API_KEY = os.getenv("AVIATION_EDGE_API_KEY")
BASE_URL = "https://aviation-edge.com/v2/public"

def validate_api_key(**context):
    """Validate Aviation Edge API key is configured"""
    if not API_KEY:
        raise AirflowException(
            "Aviation Edge API key not configured. "
            "Run: airflow variables set AVIATION_EDGE_API_KEY 'your-key'"
        )
    logger.info("✅ API key validated")
    return True

def fetch_active_flights(**context):
    """Fetch real-time active flights from Aviation Edge API"""
    
    execution_date = context['execution_date']
    
    # Flights Status API - Get real flight data
    url = f"{BASE_URL}/flights"
    params = {
        'key': API_KEY,
        'status': 'en-route',  # Get active flights
        'limit': 100
    }
    
    try:
        logger.info(f"Fetching active flights for {execution_date}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Handle API response
        if isinstance(data, dict) and 'error' in data:
            raise AirflowException(f"API Error: {data.get('error', {}).get('text', 'Unknown error')}")
        
        flights = []
        for flight in data[:50]:  # Process first 50 flights
            processed_flight = {
                'flight_id': flight.get('flight', {}).get('iataNumber', 'UNKNOWN'),
                'icao': flight.get('flight', {}).get('icaoNumber'),
                'airline': flight.get('airline', {}).get('name', 'Unknown'),
                'departure': flight.get('departure', {}).get('iataCode', 'UNKNOWN'),
                'arrival': flight.get('arrival', {}).get('iataCode', 'UNKNOWN'),
                'status': flight.get('status', 'unknown').lower(),
                'scheduled_departure': flight.get('departure', {}).get('scheduledTime'),
                'actual_departure': flight.get('departure', {}).get('actualTime'),
                'scheduled_arrival': flight.get('arrival', {}).get('scheduledTime'),
                'estimated_arrival': flight.get('arrival', {}).get('estimatedTime'),
                'delay': flight.get('departure', {}).get('delay', 0),
                'aircraft': {
                    'model': flight.get('aircraft', {}).get('modelText', 'Unknown'),
                    'registration': flight.get('aircraft', {}).get('regNumber')
                },
                'geography': {
                    'latitude': flight.get('geography', {}).get('latitude'),
                    'longitude': flight.get('geography', {}).get('longitude'),
                    'altitude': flight.get('geography', {}).get('altitude'),
                    'speed': flight.get('speed', {}).get('horizontal')
                }
            }
            flights.append(processed_flight)
        
        logger.info(f"✅ Fetched {len(flights)} real flights")
        
        # Store in XCom for downstream tasks
        context['ti'].xcom_push(key='flight_data', value=flights)
        context['ti'].xcom_push(key='fetch_timestamp', value=datetime.now().isoformat())
        
        # Log statistics
        stats = {
            'total_flights': len(flights),
            'airlines': len(set(f['airline'] for f in flights)),
            'airports': len(set([f['departure'] for f in flights] + [f['arrival'] for f in flights]))
        }
        context['ti'].xcom_push(key='fetch_stats', value=stats)
        
        return flights
        
    except requests.exceptions.RequestException as e:
        logger.error(f"API request failed: {e}")
        raise AirflowException(f"Failed to fetch flight data: {e}")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        raise

def analyze_delays(**context):
    """Analyze flight delays from real data"""
    
    flights = context['ti'].xcom_pull(task_ids='fetch_active_flights', key='flight_data')
    
    if not flights:
        raise AirflowException("No flight data available for analysis")
    
    delayed_flights = []
    on_time_flights = []
    cancelled_flights = []
    
    for flight in flights:
        delay_mins = flight.get('delay', 0)
        status = flight.get('status', '').lower()
        
        if status in ['cancelled', 'canceled']:
            cancelled_flights.append(flight)
        elif delay_mins > 15:  # Consider delayed if > 15 minutes
            flight['delay_category'] = 'minor' if delay_mins < 60 else 'major'
            delayed_flights.append(flight)
        else:
            on_time_flights.append(flight)
    
    # Calculate metrics
    metrics = {
        'total_analyzed': len(flights),
        'on_time': len(on_time_flights),
        'delayed': len(delayed_flights),
        'cancelled': len(cancelled_flights),
        'on_time_percentage': round((len(on_time_flights) / len(flights)) * 100, 2) if flights else 0,
        'avg_delay_mins': round(sum(f.get('delay', 0) for f in delayed_flights) / len(delayed_flights), 2) if delayed_flights else 0,
        'worst_delays': sorted(delayed_flights, key=lambda x: x.get('delay', 0), reverse=True)[:5]
    }
    
    logger.info(f"📊 Delay Analysis Complete:")
    logger.info(f"  - On-time: {metrics['on_time']} ({metrics['on_time_percentage']}%)")
    logger.info(f"  - Delayed: {metrics['delayed']}")
    logger.info(f"  - Cancelled: {metrics['cancelled']}")
    
    # Store results
    context['ti'].xcom_push(key='delay_analysis', value=metrics)
    context['ti'].xcom_push(key='delayed_flights', value=delayed_flights)
    context['ti'].xcom_push(key='cancelled_flights', value=cancelled_flights)
    
    # Determine if alerts needed
    alert_needed = metrics['delayed'] > 10 or metrics['cancelled'] > 2
    context['ti'].xcom_push(key='alert_needed', value=alert_needed)
    
    return metrics

def check_airport_status(**context):
    """Check specific airport conditions using Aviation Edge API"""
    
    # Monitor these major airports
    monitored_airports = Variable.get("monitored_airports", 
                                     default_var="JFK,LAX,ORD,ATL,DFW").split(",")
    
    airport_status = {}
    
    for airport_code in monitored_airports:
        try:
            # Airport Timetable API
            url = f"{BASE_URL}/timetable"
            params = {
                'key': API_KEY,
                'iataCode': airport_code,
                'type': 'departure'
            }
            
            response = requests.get(url, params=params, timeout=15)
            
            if response.status_code == 200:
                data = response.json()
                
                if isinstance(data, list):
                    # Calculate airport metrics
                    delays = [f.get('departure', {}).get('delay', 0) for f in data if f.get('departure')]
                    
                    airport_status[airport_code] = {
                        'total_flights': len(data),
                        'avg_delay': round(sum(delays) / len(delays), 2) if delays else 0,
                        'max_delay': max(delays) if delays else 0,
                        'status': 'normal' if sum(delays) / len(delays) < 30 else 'congested'
                    }
                    
        except Exception as e:
            logger.warning(f"Failed to fetch data for {airport_code}: {e}")
            airport_status[airport_code] = {'status': 'unknown', 'error': str(e)}
    
    logger.info(f"✅ Checked {len(airport_status)} airports")
    context['ti'].xcom_push(key='airport_status', value=airport_status)
    
    return airport_status

def generate_alerts(**context):
    """Generate alerts based on real flight data analysis"""
    
    delay_analysis = context['ti'].xcom_pull(task_ids='analyze_delays', key='delay_analysis')
    delayed_flights = context['ti'].xcom_pull(task_ids='analyze_delays', key='delayed_flights')
    cancelled_flights = context['ti'].xcom_pull(task_ids='analyze_delays', key='cancelled_flights')
    airport_status = context['ti'].xcom_pull(task_ids='check_airport_status', key='airport_status')
    
    alerts = []
    
    # Check delay thresholds
    if delay_analysis['delayed'] > 10:
        alerts.append({
            'type': 'HIGH_DELAYS',
            'severity': 'warning',
            'message': f"High number of delays detected: {delay_analysis['delayed']} flights delayed",
            'details': delay_analysis['worst_delays']
        })
    
    # Check cancellations
    if delay_analysis['cancelled'] > 2:
        alerts.append({
            'type': 'CANCELLATIONS',
            'severity': 'critical',
            'message': f"{delay_analysis['cancelled']} flights cancelled",
            'affected_flights': [f['flight_id'] for f in cancelled_flights[:5]]
        })
    
    # Check airport congestion
    congested_airports = [code for code, status in airport_status.items() 
                          if status.get('status') == 'congested']
    if congested_airports:
        alerts.append({
            'type': 'AIRPORT_CONGESTION',
            'severity': 'warning',
            'message': f"Airports experiencing congestion: {', '.join(congested_airports)}",
            'details': {code: airport_status[code] for code in congested_airports}
        })
    
    # Store alerts
    context['ti'].xcom_push(key='alerts', value=alerts)
    
    if alerts:
        logger.warning(f"⚠️ Generated {len(alerts)} alerts")
        # Format alert message
        alert_text = "FLYWISE MONITORING ALERTS\n" + "="*40 + "\n"
        for alert in alerts:
            alert_text += f"\n[{alert['severity'].upper()}] {alert['type']}\n"
            alert_text += f"{alert['message']}\n"
        
        context['ti'].xcom_push(key='alert_message', value=alert_text)
        return True
    else:
        logger.info("✅ No alerts needed - all systems normal")
        return False

def update_dashboard_metrics(**context):
    """Update dashboard with real metrics"""
    
    flight_data = context['ti'].xcom_pull(task_ids='fetch_active_flights', key='flight_data')
    delay_analysis = context['ti'].xcom_pull(task_ids='analyze_delays', key='delay_analysis')
    airport_status = context['ti'].xcom_pull(task_ids='check_airport_status', key='airport_status')
    fetch_timestamp = context['ti'].xcom_pull(task_ids='fetch_active_flights', key='fetch_timestamp')
    
    dashboard_data = {
        'timestamp': fetch_timestamp,
        'execution_date': context['execution_date'].isoformat(),
        'summary': {
            'total_flights_monitored': len(flight_data),
            'on_time_percentage': delay_analysis['on_time_percentage'],
            'delayed_flights': delay_analysis['delayed'],
            'cancelled_flights': delay_analysis['cancelled'],
            'average_delay_mins': delay_analysis['avg_delay_mins']
        },
        'airport_status': airport_status,
        'top_delays': delay_analysis.get('worst_delays', []),
        'data_source': 'Aviation Edge API',
        'refresh_interval_mins': 15
    }
    
    # In production, this would update a real dashboard (Grafana, Tableau, etc.)
    logger.info("📊 Dashboard updated with real-time data")
    logger.info(json.dumps(dashboard_data['summary'], indent=2))
    
    # Store for potential downstream use
    context['ti'].xcom_push(key='dashboard_data', value=dashboard_data)
    
    return dashboard_data

# Define the DAG
dag = DAG(
    'flywise_flight_monitoring_realtime',
    default_args=default_args,
    description='Real-time flight monitoring with Aviation Edge API',
    schedule='*/15 * * * *',  # Every 15 minutes
    catchup=False,
    max_active_runs=1,
    tags=['monitoring', 'realtime', 'api', 'production'],
)

# Task definitions
validate_api = PythonOperator(
    task_id='validate_api_key',
    python_callable=validate_api_key,
    dag=dag
)

fetch_flights = PythonOperator(
    task_id='fetch_active_flights',
    python_callable=fetch_active_flights,
    dag=dag
)

analyze = PythonOperator(
    task_id='analyze_delays',
    python_callable=analyze_delays,
    dag=dag
)

check_airports = PythonOperator(
    task_id='check_airport_status',
    python_callable=check_airport_status,
    dag=dag
)

generate_alert = PythonOperator(
    task_id='generate_alerts',
    python_callable=generate_alerts,
    dag=dag
)

update_dashboard = PythonOperator(
    task_id='update_dashboard_metrics',
    python_callable=update_dashboard_metrics,
    trigger_rule='none_failed',
    dag=dag
)

# Define task dependencies
validate_api >> fetch_flights >> [analyze, check_airports] >> generate_alert >> update_dashboard