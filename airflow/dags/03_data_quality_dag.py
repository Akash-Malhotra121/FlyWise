"""
Data Quality Monitoring DAG with Aviation Edge API
Monitor API health, data quality, and system performance
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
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
    'email': Variable.get("alert_email", default_var="dataops@flywise.com"),
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

def check_api_health(**context):
    """Check Aviation Edge API health and response times"""
    
    health_checks = []
    
    # Test different endpoints
    endpoints = [
        {'name': 'flights', 'url': f"{BASE_URL}/flights", 'params': {'key': API_KEY, 'limit': 1}},
        {'name': 'airlines', 'url': f"{BASE_URL}/airlineDatabase", 'params': {'key': API_KEY, 'codeIataAirline': 'AA'}},
        {'name': 'airports', 'url': f"{BASE_URL}/airportDatabase", 'params': {'key': API_KEY, 'codeIataAirport': 'JFK'}},
    ]
    
    for endpoint in endpoints:
        try:
            start_time = datetime.now()
            response = requests.get(endpoint['url'], params=endpoint['params'], timeout=10)
            response_time = (datetime.now() - start_time).total_seconds()
            
            health_checks.append({
                'endpoint': endpoint['name'],
                'status_code': response.status_code,
                'response_time_seconds': round(response_time, 3),
                'healthy': response.status_code == 200,
                'timestamp': datetime.now().isoformat()
            })
            
        except Exception as e:
            health_checks.append({
                'endpoint': endpoint['name'],
                'status_code': None,
                'response_time_seconds': None,
                'healthy': False,
                'error': str(e),
                'timestamp': datetime.now().isoformat()
            })
    
    # Calculate overall health
    healthy_count = sum(1 for check in health_checks if check['healthy'])
    health_score = (healthy_count / len(health_checks)) * 100
    
    api_health = {
        'overall_health': health_score,
        'status': 'healthy' if health_score == 100 else 'degraded' if health_score >= 66 else 'unhealthy',
        'checks': health_checks,
        'avg_response_time': round(
            sum(c['response_time_seconds'] for c in health_checks if c.get('response_time_seconds')) / 
            len([c for c in health_checks if c.get('response_time_seconds')]), 3
        ) if any(c.get('response_time_seconds') for c in health_checks) else None
    }
    
    logger.info(f"✅ API Health: {api_health['status']} ({health_score}%)")
    context['ti'].xcom_push(key='api_health', value=api_health)
    
    if health_score < 66:
        raise AirflowException(f"API health critical: {health_score}%")
    
    return api_health

def check_data_freshness(**context):
    """Verify data is being updated regularly"""
    
    execution_date = context['execution_date']
    
    # Check flight data freshness
    url = f"{BASE_URL}/flights"
    params = {
        'key': API_KEY,
        'status': 'en-route',
        'limit': 100
    }
    
    try:
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        
        flights = response.json()
        
        if isinstance(flights, list) and flights:
            # Check timestamps
            current_time = datetime.now()
            fresh_flights = 0
            stale_flights = 0
            
            for flight in flights[:50]:
                # Check if flight has recent updates
                last_update = flight.get('system', {}).get('updated')
                if last_update:
                    update_time = datetime.fromisoformat(last_update.replace('Z', '+00:00'))
                    age_minutes = (current_time - update_time).total_seconds() / 60
                    
                    if age_minutes < 30:  # Data updated within 30 minutes
                        fresh_flights += 1
                    else:
                        stale_flights += 1
            
            freshness_score = (fresh_flights / (fresh_flights + stale_flights)) * 100 if (fresh_flights + stale_flights) > 0 else 0
            
        else:
            freshness_score = 0
            
    except Exception as e:
        logger.error(f"Failed to check data freshness: {e}")
        freshness_score = 0
    
    freshness_report = {
        'freshness_score': round(freshness_score, 2),
        'status': 'fresh' if freshness_score >= 80 else 'acceptable' if freshness_score >= 60 else 'stale',
        'check_time': datetime.now().isoformat(),
        'recommendation': 'Data is current' if freshness_score >= 80 else 'Consider increasing refresh frequency'
    }
    
    logger.info(f"📊 Data Freshness: {freshness_report['status']} ({freshness_score}%)")
    context['ti'].xcom_push(key='freshness_report', value=freshness_report)
    
    return freshness_report

def validate_data_completeness(**context):
    """Check for missing or incomplete data fields"""
    
    # Fetch sample data for validation
    url = f"{BASE_URL}/flights"
    params = {
        'key': API_KEY,
        'status': 'en-route',
        'limit': 200
    }
    
    try:
        response = requests.get(url, params=params, timeout=20)
        response.raise_for_status()
        
        flights = response.json()
        
        if isinstance(flights, list) and flights:
            df = pd.DataFrame(flights)
            
            # Check critical fields
            critical_fields = [
                'flight.iataNumber',
                'departure.iataCode', 
                'arrival.iataCode',
                'status',
                'airline.iataCode'
            ]
            
            completeness_checks = []
            
            for field in critical_fields:
                # Handle nested fields
                if '.' in field:
                    parts = field.split('.')
                    missing_count = sum(1 for flight in flights 
                                      if not flight.get(parts[0], {}).get(parts[1]))
                else:
                    missing_count = sum(1 for flight in flights if not flight.get(field))
                
                completeness_pct = ((len(flights) - missing_count) / len(flights)) * 100
                
                completeness_checks.append({
                    'field': field,
                    'completeness': round(completeness_pct, 2),
                    'missing_count': missing_count,
                    'total_records': len(flights),
                    'status': 'complete' if completeness_pct >= 95 else 'incomplete'
                })
            
            overall_completeness = sum(c['completeness'] for c in completeness_checks) / len(completeness_checks)
            
        else:
            overall_completeness = 0
            completeness_checks = []
            
    except Exception as e:
        logger.error(f"Failed to validate completeness: {e}")
        overall_completeness = 0
        completeness_checks = []
    
    completeness_report = {
        'overall_completeness': round(overall_completeness, 2),
        'status': 'complete' if overall_completeness >= 95 else 'acceptable' if overall_completeness >= 85 else 'incomplete',
        'field_checks': completeness_checks,
        'check_time': datetime.now().isoformat()
    }
    
    logger.info(f"✅ Data Completeness: {completeness_report['status']} ({overall_completeness}%)")
    context['ti'].xcom_push(key='completeness_report', value=completeness_report)
    
    return completeness_report

def validate_data_accuracy(**context):
    """Validate data accuracy and consistency"""
    
    accuracy_checks = []
    
    # Fetch sample data
    url = f"{BASE_URL}/flights"
    params = {
        'key': API_KEY,
        'status': 'en-route',
        'limit': 100
    }
    
    try:
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        
        flights = response.json()
        
        if isinstance(flights, list) and flights:
            # Accuracy checks
            
            # 1. Valid IATA codes
            invalid_iata = 0
            for flight in flights:
                dep = flight.get('departure', {}).get('iataCode', '')
                arr = flight.get('arrival', {}).get('iataCode', '')
                if dep and (len(dep) != 3 or not dep.isalpha()):
                    invalid_iata += 1
                if arr and (len(arr) != 3 or not arr.isalpha()):
                    invalid_iata += 1
            
            iata_accuracy = ((len(flights) * 2 - invalid_iata) / (len(flights) * 2)) * 100
            
            accuracy_checks.append({
                'check': 'iata_code_validation',
                'accuracy': round(iata_accuracy, 2),
                'errors': invalid_iata,
                'status': 'pass' if iata_accuracy >= 98 else 'fail'
            })
            
            # 2. Logical consistency (arrival after departure)
            time_errors = 0
            for flight in flights:
                dep_time = flight.get('departure', {}).get('scheduledTime')
                arr_time = flight.get('arrival', {}).get('scheduledTime')
                if dep_time and arr_time:
                    try:
                        if pd.to_datetime(dep_time) >= pd.to_datetime(arr_time):
                            time_errors += 1
                    except:
                        pass
            
            time_accuracy = ((len(flights) - time_errors) / len(flights)) * 100 if flights else 100
            
            accuracy_checks.append({
                'check': 'time_consistency',
                'accuracy': round(time_accuracy, 2),
                'errors': time_errors,
                'status': 'pass' if time_accuracy >= 95 else 'fail'
            })
            
            # 3. Status validation
            valid_statuses = ['active', 'scheduled', 'en-route', 'landed', 'cancelled', 'delayed', 'diverted']
            status_errors = sum(1 for f in flights if f.get('status', '').lower() not in valid_statuses)
            status_accuracy = ((len(flights) - status_errors) / len(flights)) * 100
            
            accuracy_checks.append({
                'check': 'status_validation',
                'accuracy': round(status_accuracy, 2),
                'errors': status_errors,
                'status': 'pass' if status_accuracy >= 98 else 'fail'
            })
            
    except Exception as e:
        logger.error(f"Failed to validate accuracy: {e}")
    
    overall_accuracy = sum(c['accuracy'] for c in accuracy_checks) / len(accuracy_checks) if accuracy_checks else 0
    
    accuracy_report = {
        'overall_accuracy': round(overall_accuracy, 2),
        'status': 'accurate' if overall_accuracy >= 95 else 'acceptable' if overall_accuracy >= 85 else 'inaccurate',
        'checks': accuracy_checks,
        'check_time': datetime.now().isoformat()
    }
    
    logger.info(f"✅ Data Accuracy: {accuracy_report['status']} ({overall_accuracy}%)")
    context['ti'].xcom_push(key='accuracy_report', value=accuracy_report)
    
    return accuracy_report

def check_data_volume(**context):
    """Monitor data volume and detect anomalies"""
    
    # Check current data volume
    endpoints_to_check = [
        {'name': 'active_flights', 'url': f"{BASE_URL}/flights", 'params': {'key': API_KEY, 'status': 'en-route', 'limit': 1000}},
        {'name': 'scheduled_flights', 'url': f"{BASE_URL}/flights", 'params': {'key': API_KEY, 'status': 'scheduled', 'limit': 1000}},
    ]
    
    volume_checks = []
    
    for endpoint in endpoints_to_check:
        try:
            response = requests.get(endpoint['url'], params=endpoint['params'], timeout=20)
            response.raise_for_status()
            
            data = response.json()
            count = len(data) if isinstance(data, list) else 0
            
            # Get expected volume from variables or use defaults
            expected_min = Variable.get(f"expected_min_{endpoint['name']}", default_var=50)
            expected_max = Variable.get(f"expected_max_{endpoint['name']}", default_var=500)
            
            volume_checks.append({
                'data_type': endpoint['name'],
                'count': count,
                'expected_range': f"{expected_min}-{expected_max}",
                'status': 'normal' if expected_min <= count <= expected_max else 'anomaly',
                'anomaly_type': 'low' if count < expected_min else 'high' if count > expected_max else None
            })
            
        except Exception as e:
            logger.error(f"Failed to check volume for {endpoint['name']}: {e}")
            volume_checks.append({
                'data_type': endpoint['name'],
                'count': 0,
                'status': 'error',
                'error': str(e)
            })
    
    # Calculate volume score
    normal_checks = sum(1 for check in volume_checks if check['status'] == 'normal')
    volume_score = (normal_checks / len(volume_checks)) * 100 if volume_checks else 0
    
    volume_report = {
        'volume_score': round(volume_score, 2),
        'status': 'normal' if volume_score == 100 else 'warning' if volume_score >= 50 else 'anomaly',
        'checks': volume_checks,
        'total_records': sum(c.get('count', 0) for c in volume_checks),
        'check_time': datetime.now().isoformat()
    }
    
    logger.info(f"📊 Data Volume: {volume_report['status']} (score: {volume_score}%)")
    context['ti'].xcom_push(key='volume_report', value=volume_report)
    
    return volume_report

def generate_quality_report(**context):
    """Generate comprehensive data quality report"""
    
    # Collect all quality checks
    api_health = context['ti'].xcom_pull(task_ids='check_api_health', key='api_health')
    freshness = context['ti'].xcom_pull(task_ids='check_data_freshness', key='freshness_report')
    completeness = context['ti'].xcom_pull(task_ids='validate_data_completeness', key='completeness_report')
    accuracy = context['ti'].xcom_pull(task_ids='validate_data_accuracy', key='accuracy_report')
    volume = context['ti'].xcom_pull(task_ids='check_data_volume', key='volume_report')
    
    # Calculate overall quality score
    scores = {
        'api_health': api_health['overall_health'],
        'freshness': freshness['freshness_score'],
        'completeness': completeness['overall_completeness'],
        'accuracy': accuracy['overall_accuracy'],
        'volume': volume['volume_score']
    }
    
    weights = {
        'api_health': 0.25,
        'freshness': 0.20,
        'completeness': 0.20,
        'accuracy': 0.25,
        'volume': 0.10
    }
    
    overall_score = sum(scores[k] * weights[k] for k in scores)
    
    # Determine issues and recommendations
    issues = []
    recommendations = []
    
    if scores['api_health'] < 100:
        issues.append('API experiencing issues')
        recommendations.append('Contact Aviation Edge support if issues persist')
    
    if scores['freshness'] < 80:
        issues.append('Data staleness detected')
        recommendations.append('Increase monitoring frequency or check API subscription limits')
    
    if scores['completeness'] < 95:
        issues.append('Missing critical data fields')
        recommendations.append('Review API response handling and consider data validation rules')
    
    if scores['accuracy'] < 95:
        issues.append('Data accuracy below threshold')
        recommendations.append('Implement additional validation checks')
    
    if scores['volume'] < 100:
        issues.append('Abnormal data volumes detected')
        recommendations.append('Investigate volume anomalies and adjust thresholds if needed')
    
    # Generate report
    quality_report = {
        'report_id': f"quality_{context['execution_date'].strftime('%Y%m%d_%H%M')}",
        'timestamp': datetime.now().isoformat(),
        'overall_score': round(overall_score, 2),
        'grade': 'A' if overall_score >= 95 else 'B' if overall_score >= 85 else 'C' if overall_score >= 75 else 'D' if overall_score >= 60 else 'F',
        'status': 'excellent' if overall_score >= 95 else 'good' if overall_score >= 85 else 'fair' if overall_score >= 75 else 'poor' if overall_score >= 60 else 'critical',
        'scores': scores,
        'weights': weights,
        'details': {
            'api_health': api_health,
            'freshness': freshness,
            'completeness': completeness,
            'accuracy': accuracy,
            'volume': volume
        },
        'issues': issues,
        'recommendations': recommendations,
        'alert_required': overall_score < 75
    }
    
    logger.info(f"📊 Quality Report Generated")
    logger.info(f"  Overall Score: {overall_score:.1f}% (Grade: {quality_report['grade']})")
    logger.info(f"  Status: {quality_report['status']}")
    
    if issues:
        logger.warning(f"  Issues: {', '.join(issues)}")
    
    context['ti'].xcom_push(key='quality_report', value=quality_report)
    
    return quality_report

def send_quality_alerts(**context):
    """Send alerts for quality issues"""
    
    report = context['ti'].xcom_pull(task_ids='generate_quality_report', key='quality_report')
    
    if report['alert_required']:
        alert_message = f"""
DATA QUALITY ALERT - Aviation Edge API Monitoring

Overall Quality Score: {report['overall_score']}% (Grade: {report['grade']})
Status: {report['status'].upper()}

SCORES BY CATEGORY:
- API Health: {report['scores']['api_health']}%
- Data Freshness: {report['scores']['freshness']}%
- Completeness: {report['scores']['completeness']}%
- Accuracy: {report['scores']['accuracy']}%
- Volume: {report['scores']['volume']}%

ISSUES DETECTED:
{chr(10).join('• ' + issue for issue in report['issues'])}

RECOMMENDATIONS:
{chr(10).join('• ' + rec for rec in report['recommendations'])}

Report ID: {report['report_id']}
Generated: {report['timestamp']}
        """
        
        logger.warning("⚠️ Quality Alert Triggered")
        logger.info(alert_message)
        
        # In production, send actual alerts (email, Slack, PagerDuty)
        context['ti'].xcom_push(key='alert_sent', value=True)
        context['ti'].xcom_push(key='alert_message', value=alert_message)
        
    else:
        logger.info("✅ Data quality within acceptable range - no alerts needed")
        context['ti'].xcom_push(key='alert_sent', value=False)
    
    return report['alert_required']

# Create DAG
dag = DAG(
    'flywise_data_quality_monitoring',
    default_args=default_args,
    description='Monitor Aviation Edge API and data quality',
    schedule='0 */6 * * *',  # Every 6 hours
    catchup=False,
    max_active_runs=1,
    tags=['monitoring', 'data-quality', 'api', 'production'],
)

# Define tasks
api_health = PythonOperator(
    task_id='check_api_health',
    python_callable=check_api_health,
    dag=dag
)

data_freshness = PythonOperator(
    task_id='check_data_freshness',
    python_callable=check_data_freshness,
    dag=dag
)

data_completeness = PythonOperator(
    task_id='validate_data_completeness',
    python_callable=validate_data_completeness,
    dag=dag
)

data_accuracy = PythonOperator(
    task_id='validate_data_accuracy',
    python_callable=validate_data_accuracy,
    dag=dag
)

data_volume = PythonOperator(
    task_id='check_data_volume',
    python_callable=check_data_volume,
    dag=dag
)

generate_report = PythonOperator(
    task_id='generate_quality_report',
    python_callable=generate_quality_report,
    trigger_rule='all_done',  # Run even if some checks fail
    dag=dag
)

send_alerts = PythonOperator(
    task_id='send_quality_alerts',
    python_callable=send_quality_alerts,
    dag=dag
)

# Define dependencies - all checks run in parallel, then report generation
[api_health, data_freshness, data_completeness, data_accuracy, data_volume] >> generate_report >> send_alerts