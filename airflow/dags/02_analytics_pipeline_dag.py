"""
Analytics Pipeline DAG with Aviation Edge API
Process and analyze real flight data for business insights
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.python import BranchPythonOperator
from airflow.models import Variable
from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
import requests
import pandas as pd
import json
import logging
from typing import Dict, List
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv('/Users/akashmalhotra/flywise/.env')

logger = logging.getLogger(__name__)

# Configuration
API_KEY = os.getenv("AVIATION_EDGE_API_KEY")
BASE_URL = "https://aviation-edge.com/v2/public"

default_args = {
    'owner': 'flywise',
    'depends_on_past': False,
    'start_date': datetime(2024, 11, 1),
    'email_on_failure': True,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def extract_historical_flights(**context):
    """Extract historical flight data for analytics"""
    
    execution_date = context['execution_date']
    
    # Fetch historical data from Aviation Edge
    url = f"{BASE_URL}/flightsHistory"
    
    # Get flights for specific date range
    params = {
        'key': API_KEY,
        'code': 'AA',  # Start with American Airlines as example
        'date_from': (execution_date - timedelta(days=1)).strftime('%Y-%m-%d'),
        'date_to': execution_date.strftime('%Y-%m-%d'),
        'limit': 300
    }
    
    all_flights = []
    
    # Fetch data for multiple airlines
    airlines = Variable.get("analytics_airlines", default_var="AA,DL,UA,WN,B6").split(",")
    
    for airline_code in airlines:
        try:
            params['code'] = airline_code
            response = requests.get(url, params=params, timeout=30)
            
            if response.status_code == 200:
                data = response.json()
                if isinstance(data, list):
                    for flight in data:
                        processed = {
                            'date': execution_date.strftime('%Y-%m-%d'),
                            'airline_code': airline_code,
                            'flight_number': flight.get('flight', {}).get('iataNumber'),
                            'departure_airport': flight.get('departure', {}).get('iataCode'),
                            'arrival_airport': flight.get('arrival', {}).get('iataCode'),
                            'scheduled_departure': flight.get('departure', {}).get('scheduledTime'),
                            'actual_departure': flight.get('departure', {}).get('actualTime'),
                            'scheduled_arrival': flight.get('arrival', {}).get('scheduledTime'),
                            'actual_arrival': flight.get('arrival', {}).get('actualTime'),
                            'departure_delay': flight.get('departure', {}).get('delay', 0),
                            'arrival_delay': flight.get('arrival', {}).get('delay', 0),
                            'status': flight.get('status'),
                            'aircraft_type': flight.get('aircraft', {}).get('modelText'),
                            'flight_duration': None  # Will calculate in transform
                        }
                        all_flights.append(processed)
                        
        except Exception as e:
            logger.warning(f"Failed to fetch data for {airline_code}: {e}")
    
    logger.info(f"✅ Extracted {len(all_flights)} historical flights")
    context['ti'].xcom_push(key='raw_flight_data', value=all_flights)
    
    return len(all_flights)

def extract_route_data(**context):
    """Extract route information for analysis"""
    
    # Get unique routes from flight data
    flight_data = context['ti'].xcom_pull(task_ids='extract_historical_flights', key='raw_flight_data')
    
    routes = {}
    for flight in flight_data:
        route_key = f"{flight['departure_airport']}-{flight['arrival_airport']}"
        if route_key not in routes:
            routes[route_key] = {
                'departure': flight['departure_airport'],
                'arrival': flight['arrival_airport'],
                'flights': []
            }
        routes[route_key]['flights'].append(flight)
    
    # Fetch additional route data from Aviation Edge
    enriched_routes = []
    
    for route_key, route_data in list(routes.items())[:20]:  # Limit API calls
        try:
            # Routes API
            url = f"{BASE_URL}/routes"
            params = {
                'key': API_KEY,
                'departureIata': route_data['departure'],
                'arrivalIata': route_data['arrival']
            }
            
            response = requests.get(url, params=params, timeout=15)
            if response.status_code == 200:
                api_data = response.json()
                if isinstance(api_data, list) and api_data:
                    route_info = api_data[0]
                    enriched_routes.append({
                        'route': route_key,
                        'departure': route_data['departure'],
                        'arrival': route_data['arrival'],
                        'distance_km': route_info.get('distance'),
                        'flight_count': len(route_data['flights']),
                        'airlines_operating': list(set(f['airline_code'] for f in route_data['flights']))
                    })
                    
        except Exception as e:
            logger.warning(f"Could not enrich route {route_key}: {e}")
    
    logger.info(f"✅ Processed {len(enriched_routes)} routes")
    context['ti'].xcom_push(key='route_data', value=enriched_routes)
    
    return enriched_routes

def transform_flight_data(**context):
    """Transform and enrich flight data for analytics"""
    
    raw_data = context['ti'].xcom_pull(task_ids='extract_historical_flights', key='raw_flight_data')
    route_data = context['ti'].xcom_pull(task_ids='extract_route_data', key='route_data')
    
    # Convert to DataFrame for easier processing
    df = pd.DataFrame(raw_data)
    
    # Calculate flight duration where possible
    if not df.empty:
        df['scheduled_departure'] = pd.to_datetime(df['scheduled_departure'], errors='coerce')
        df['scheduled_arrival'] = pd.to_datetime(df['scheduled_arrival'], errors='coerce')
        df['actual_departure'] = pd.to_datetime(df['actual_departure'], errors='coerce')
        df['actual_arrival'] = pd.to_datetime(df['actual_arrival'], errors='coerce')
        
        # Calculate durations
        df['scheduled_duration_mins'] = (df['scheduled_arrival'] - df['scheduled_departure']).dt.total_seconds() / 60
        df['actual_duration_mins'] = (df['actual_arrival'] - df['actual_departure']).dt.total_seconds() / 60
        
        # Categorize delays
        df['delay_category'] = pd.cut(
            df['departure_delay'].fillna(0),
            bins=[-float('inf'), 0, 15, 60, float('inf')],
            labels=['early/on-time', 'minor', 'moderate', 'severe']
        )
        
        # Add route information
        df['route'] = df['departure_airport'] + '-' + df['arrival_airport']
        
        # Performance metrics
        df['on_time'] = df['departure_delay'].fillna(0) <= 15
        
    transformed_data = df.to_dict('records')
    
    logger.info(f"✅ Transformed {len(transformed_data)} flight records")
    context['ti'].xcom_push(key='transformed_data', value=transformed_data)
    
    return len(transformed_data)

def calculate_airline_kpis(**context):
    """Calculate airline KPIs from real data"""
    
    data = context['ti'].xcom_pull(task_ids='transform_flight_data', key='transformed_data')
    df = pd.DataFrame(data)
    
    if df.empty:
        raise AirflowException("No data available for KPI calculation")
    
    airline_kpis = {}
    
    for airline in df['airline_code'].unique():
        airline_df = df[df['airline_code'] == airline]
        
        kpis = {
            'airline_code': airline,
            'total_flights': len(airline_df),
            'on_time_performance': round((airline_df['on_time'].sum() / len(airline_df)) * 100, 2),
            'avg_departure_delay': round(airline_df['departure_delay'].mean(), 2),
            'avg_arrival_delay': round(airline_df['arrival_delay'].mean(), 2),
            'cancellation_rate': round((airline_df['status'] == 'cancelled').sum() / len(airline_df) * 100, 2),
            'delay_categories': airline_df['delay_category'].value_counts().to_dict(),
            'total_routes': airline_df['route'].nunique(),
            'busiest_route': airline_df['route'].mode()[0] if not airline_df['route'].mode().empty else None,
            'avg_flight_duration': round(airline_df['scheduled_duration_mins'].mean(), 2) if 'scheduled_duration_mins' in airline_df else None
        }
        
        airline_kpis[airline] = kpis
    
    logger.info("✅ Calculated KPIs for all airlines")
    context['ti'].xcom_push(key='airline_kpis', value=airline_kpis)
    
    return airline_kpis

def calculate_route_performance(**context):
    """Analyze route performance metrics"""
    
    data = context['ti'].xcom_pull(task_ids='transform_flight_data', key='transformed_data')
    route_info = context['ti'].xcom_pull(task_ids='extract_route_data', key='route_data')
    
    df = pd.DataFrame(data)
    
    if df.empty:
        return {}
    
    route_metrics = {}
    
    for route in df['route'].unique():
        route_df = df[df['route'] == route]
        
        metrics = {
            'route': route,
            'total_flights': len(route_df),
            'airlines': list(route_df['airline_code'].unique()),
            'avg_delay': round(route_df['departure_delay'].mean(), 2),
            'on_time_performance': round((route_df['on_time'].sum() / len(route_df)) * 100, 2),
            'most_delayed_airline': route_df.groupby('airline_code')['departure_delay'].mean().idxmax() if len(route_df['airline_code'].unique()) > 1 else None,
            'peak_delay_time': None  # Would need time-based analysis
        }
        
        # Add distance if available
        route_data = next((r for r in route_info if r['route'] == route), None)
        if route_data:
            metrics['distance_km'] = route_data.get('distance_km')
        
        route_metrics[route] = metrics
    
    logger.info(f"✅ Analyzed {len(route_metrics)} routes")
    context['ti'].xcom_push(key='route_metrics', value=route_metrics)
    
    return route_metrics

def quality_check_branch(**context):
    """Decide if data quality is sufficient for reporting"""
    
    transformed_data = context['ti'].xcom_pull(task_ids='transform_flight_data', key='transformed_data')
    airline_kpis = context['ti'].xcom_pull(task_ids='calculate_airline_kpis', key='airline_kpis')
    
    quality_score = 100
    issues = []
    
    # Check data volume
    if len(transformed_data) < 50:
        quality_score -= 30
        issues.append("Low data volume")
    
    # Check data completeness
    df = pd.DataFrame(transformed_data)
    null_percentage = df.isnull().sum().sum() / (len(df) * len(df.columns)) * 100
    if null_percentage > 20:
        quality_score -= 20
        issues.append(f"High null rate: {null_percentage:.1f}%")
    
    # Check KPI calculation success
    if not airline_kpis:
        quality_score -= 50
        issues.append("KPI calculation failed")
    
    context['ti'].xcom_push(key='quality_score', value=quality_score)
    context['ti'].xcom_push(key='quality_issues', value=issues)
    
    logger.info(f"📊 Data Quality Score: {quality_score}%")
    
    if quality_score >= 70:
        return 'generate_analytics_report'
    else:
        return 'handle_quality_issues'

def generate_analytics_report(**context):
    """Generate comprehensive analytics report"""
    
    execution_date = context['execution_date']
    airline_kpis = context['ti'].xcom_pull(task_ids='calculate_airline_kpis', key='airline_kpis')
    route_metrics = context['ti'].xcom_pull(task_ids='calculate_route_performance', key='route_metrics')
    quality_score = context['ti'].xcom_pull(task_ids='quality_check_branch', key='quality_score')
    
    # Create report
    report = {
        'report_id': f"flywise_analytics_{execution_date.strftime('%Y%m%d')}",
        'generated_at': datetime.now().isoformat(),
        'data_date': execution_date.strftime('%Y-%m-%d'),
        'quality_score': quality_score,
        'executive_summary': {
            'total_airlines_analyzed': len(airline_kpis),
            'total_routes_analyzed': len(route_metrics),
            'best_performing_airline': max(airline_kpis.items(), 
                                          key=lambda x: x[1]['on_time_performance'])[0] if airline_kpis else None,
            'worst_performing_airline': min(airline_kpis.items(), 
                                          key=lambda x: x[1]['on_time_performance'])[0] if airline_kpis else None,
        },
        'airline_rankings': sorted(
            [(k, v['on_time_performance']) for k, v in airline_kpis.items()],
            key=lambda x: x[1],
            reverse=True
        ),
        'detailed_metrics': {
            'by_airline': airline_kpis,
            'by_route': route_metrics
        },
        'recommendations': generate_recommendations(airline_kpis, route_metrics)
    }
    
    logger.info("✅ Analytics report generated successfully")
    logger.info(f"📊 Top Airline: {report['executive_summary']['best_performing_airline']}")
    
    # Store report (in production, this would go to a database or S3)
    context['ti'].xcom_push(key='analytics_report', value=report)
    
    return report

def generate_recommendations(airline_kpis, route_metrics):
    """Generate actionable recommendations based on analysis"""
    
    recommendations = []
    
    # Airline-based recommendations
    for airline, kpis in airline_kpis.items():
        if kpis['on_time_performance'] < 70:
            recommendations.append({
                'type': 'performance',
                'airline': airline,
                'issue': 'Low on-time performance',
                'recommendation': f"Review operations for {airline} - OTP at {kpis['on_time_performance']}%"
            })
        
        if kpis['avg_departure_delay'] > 30:
            recommendations.append({
                'type': 'delay',
                'airline': airline,
                'issue': 'High average delays',
                'recommendation': f"Investigate delay causes for {airline} - avg {kpis['avg_departure_delay']} mins"
            })
    
    # Route-based recommendations
    problem_routes = [r for r, m in route_metrics.items() if m['on_time_performance'] < 60]
    if problem_routes:
        recommendations.append({
            'type': 'route',
            'issue': 'Problem routes identified',
            'routes': problem_routes[:5],
            'recommendation': 'Consider schedule adjustments or alternative routing'
        })
    
    return recommendations

def handle_quality_issues(**context):
    """Handle data quality issues"""
    
    issues = context['ti'].xcom_push(task_ids='quality_check_branch', key='quality_issues')
    quality_score = context['ti'].xcom_push(task_ids='quality_check_branch', key='quality_score')
    
    logger.warning(f"⚠️ Data quality below threshold: {quality_score}%")
    logger.warning(f"Issues: {', '.join(issues)}")
    
    # In production, this would trigger alerts or remediation processes
    return f"Quality issues logged: {issues}"

# Create DAG
dag = DAG(
    'flywise_analytics_pipeline_realtime',
    default_args=default_args,
    description='Analytics pipeline processing real Aviation Edge data',
    schedule='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['analytics', 'etl', 'api', 'production'],
)

# Define tasks
extract_historical = PythonOperator(
    task_id='extract_historical_flights',
    python_callable=extract_historical_flights,
    dag=dag
)

extract_routes = PythonOperator(
    task_id='extract_route_data',
    python_callable=extract_route_data,
    dag=dag
)

transform = PythonOperator(
    task_id='transform_flight_data',
    python_callable=transform_flight_data,
    dag=dag
)

calculate_airline = PythonOperator(
    task_id='calculate_airline_kpis',
    python_callable=calculate_airline_kpis,
    dag=dag
)

calculate_routes = PythonOperator(
    task_id='calculate_route_performance',
    python_callable=calculate_route_performance,
    dag=dag
)

quality_branch = BranchPythonOperator(
    task_id='quality_check_branch',
    python_callable=quality_check_branch,
    dag=dag
)

generate_report = PythonOperator(
    task_id='generate_analytics_report',
    python_callable=generate_analytics_report,
    dag=dag
)

handle_issues = PythonOperator(
    task_id='handle_quality_issues',
    python_callable=handle_quality_issues,
    dag=dag
)

# Define dependencies
extract_historical >> extract_routes >> transform
transform >> [calculate_airline, calculate_routes] >> quality_branch
quality_branch >> [generate_report, handle_issues]