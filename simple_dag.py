"""
DAG Sederhana - OpenAI Data Engineering
========================================
DAG ini mendemonstrasikan workflow sederhana dengan multiple tasks/operators
untuk monitoring dan processing data di OpenAI.

Author: Data Engineer OpenAI
Date: November 12, 2025
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
import logging

# Default arguments untuk DAG
default_args = {
    'owner': 'openai_data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 1),
    'email': ['data-eng@openai.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Python functions untuk tasks
def check_system_health(**context):
    """Check sistem health dan log hasilnya"""
    logging.info("🔍 Checking OpenAI system health...")
    
    # Simulasi health check
    metrics = {
        'cpu_usage': 45.2,
        'memory_usage': 62.8,
        'disk_usage': 38.5,
        'api_response_time': 125  # ms
    }
    
    logging.info(f"System Metrics: {metrics}")
    
    # Push ke XCom untuk task berikutnya
    context['ti'].xcom_push(key='health_metrics', value=metrics)
    
    return "System health check completed successfully"


def validate_data_sources(**context):
    """Validasi koneksi ke data sources"""
    logging.info("📊 Validating data sources...")
    
    data_sources = [
        'PostgreSQL Database',
        'S3 Bucket',
        'Redis Cache',
        'Elasticsearch Cluster'
    ]
    
    validated_sources = []
    for source in data_sources:
        logging.info(f"✓ Validating {source}...")
        validated_sources.append(source)
    
    context['ti'].xcom_push(key='validated_sources', value=validated_sources)
    
    return f"Validated {len(validated_sources)} data sources"


def process_api_logs(**context):
    """Process API request logs"""
    logging.info("🔄 Processing API logs...")
    
    # Simulasi processing logs
    log_stats = {
        'total_requests': 15847,
        'successful_requests': 15621,
        'failed_requests': 226,
        'avg_response_time': 142  # ms
    }
    
    logging.info(f"API Log Statistics: {log_stats}")
    
    return log_stats


def aggregate_metrics(**context):
    """Aggregate semua metrics dari tasks sebelumnya"""
    logging.info("📈 Aggregating all metrics...")
    
    ti = context['ti']
    
    # Pull data dari XCom
    health_metrics = ti.xcom_pull(task_ids='check_system_health', key='health_metrics')
    validated_sources = ti.xcom_pull(task_ids='validate_data_sources', key='validated_sources')
    
    aggregated_report = {
        'timestamp': datetime.now().isoformat(),
        'health_metrics': health_metrics,
        'data_sources_count': len(validated_sources) if validated_sources else 0,
        'status': 'SUCCESS'
    }
    
    logging.info(f"📋 Aggregated Report: {aggregated_report}")
    
    return "Metrics aggregation completed"


def send_notification(**context):
    """Send notification setelah semua tasks selesai"""
    logging.info("📧 Sending completion notification...")
    
    ti = context['ti']
    # Use logical_date instead of execution_date (Airflow 2.2+)
    logical_date = context.get('logical_date') or context.get('execution_date', datetime.now())
    
    notification_msg = f"""
    ========================================
    OpenAI Data Pipeline Notification
    ========================================
    Execution Date: {logical_date}
    Status: COMPLETED
    All tasks executed successfully!
    ========================================
    """
    
    logging.info(notification_msg)
    
    return "Notification sent successfully"


# Definisi DAG
with DAG(
    'openai_simple_workflow',
    default_args=default_args,
    description='Simple workflow demonstration with multiple operators',
    schedule='@daily',
    catchup=False,
    tags=['openai', 'simple', 'monitoring'],
) as dag:
    
    # Task 1: Start task
    start = EmptyOperator(
        task_id='start',
    )
    
    # Task 2: Check system health
    check_health = PythonOperator(
        task_id='check_system_health',
        python_callable=check_system_health,
    )
    
    # Task 3: Validate data sources
    validate_sources = PythonOperator(
        task_id='validate_data_sources',
        python_callable=validate_data_sources,
    )
    
    # Task 4: Process API logs menggunakan Bash
    process_logs_bash = BashOperator(
        task_id='process_logs_bash',
        bash_command='echo "Processing logs from /var/log/openai/api.log" && sleep 2 && echo "Logs processed successfully"',
    )
    
    # Task 5: Process API logs menggunakan Python
    process_logs_python = PythonOperator(
        task_id='process_api_logs',
        python_callable=process_api_logs,
    )
    
    # Task Group: Data Quality Checks
    with TaskGroup('data_quality_checks', tooltip='Run data quality checks') as quality_checks:
        
        check_completeness = BashOperator(
            task_id='check_completeness',
            bash_command='echo "Checking data completeness..." && sleep 1 && echo "✓ Completeness check passed"',
        )
        
        check_consistency = BashOperator(
            task_id='check_consistency',
            bash_command='echo "Checking data consistency..." && sleep 1 && echo "✓ Consistency check passed"',
        )
        
        check_accuracy = BashOperator(
            task_id='check_accuracy',
            bash_command='echo "Checking data accuracy..." && sleep 1 && echo "✓ Accuracy check passed"',
        )
        
        # Parallel quality checks
        [check_completeness, check_consistency, check_accuracy]
    
    # Task 6: Aggregate metrics
    aggregate = PythonOperator(
        task_id='aggregate_metrics',
        python_callable=aggregate_metrics,
    )
    
    # Task 7: Send notification
    notify = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
    )
    
    # Task 8: End task
    end = EmptyOperator(
        task_id='end',
    )
    
    # Dependencies / Task Flow
    # Start -> Parallel tasks -> Quality checks -> Aggregate -> Notify -> End
    start >> [check_health, validate_sources, process_logs_bash]
    [check_health, validate_sources] >> process_logs_python
    [process_logs_bash, process_logs_python] >> quality_checks
    quality_checks >> aggregate >> notify >> end
