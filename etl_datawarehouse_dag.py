"""
DAG ETL Data Warehouse - OpenAI Data Engineering
=================================================
DAG ini mengimplementasikan complete ETL pipeline untuk Data Warehouse OpenAI.
Pipeline ini melakukan Extract dari multiple sources, Transform data,
dan Load ke Data Warehouse dengan proper error handling.

Author: Data Engineer OpenAI
Date: November 12, 2025
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
import logging
import json
import random

# Default arguments
default_args = {
    'owner': 'openai_data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 1),
    'email': ['data-warehouse@openai.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}


# ==================== EXTRACT FUNCTIONS ====================

def extract_from_postgresql(**context):
    """Extract data dari PostgreSQL database"""
    logging.info("📥 EXTRACT: Fetching data from PostgreSQL...")
    
    # Simulasi query data dari PostgreSQL
    extracted_data = {
        'source': 'postgresql',
        'table': 'user_interactions',
        'records': [
            {'user_id': 1, 'action': 'api_call', 'timestamp': '2025-11-12 08:00:00', 'tokens': 1500},
            {'user_id': 2, 'action': 'api_call', 'timestamp': '2025-11-12 08:15:00', 'tokens': 2300},
            {'user_id': 3, 'action': 'api_call', 'timestamp': '2025-11-12 08:30:00', 'tokens': 1800},
            {'user_id': 1, 'action': 'api_call', 'timestamp': '2025-11-12 09:00:00', 'tokens': 2100},
        ],
        'row_count': 4,
        'extraction_time': datetime.now().isoformat()
    }
    
    logging.info(f"✓ Extracted {extracted_data['row_count']} records from PostgreSQL")
    
    context['ti'].xcom_push(key='postgresql_data', value=extracted_data)
    
    return extracted_data['row_count']


def extract_from_s3(**context):
    """Extract data dari S3 bucket"""
    logging.info("📥 EXTRACT: Fetching data from S3 bucket...")
    
    # Simulasi reading dari S3
    extracted_data = {
        'source': 's3',
        'bucket': 'openai-logs',
        'files': ['api_logs_2025_11_12.json', 'model_usage_2025_11_12.json'],
        'records': [
            {'request_id': 'req_001', 'model': 'gpt-4', 'response_time': 1.2, 'status': 'success'},
            {'request_id': 'req_002', 'model': 'gpt-4', 'response_time': 0.9, 'status': 'success'},
            {'request_id': 'req_003', 'model': 'dall-e-3', 'response_time': 3.5, 'status': 'success'},
            {'request_id': 'req_004', 'model': 'gpt-4', 'response_time': 1.1, 'status': 'error'},
        ],
        'row_count': 4,
        'extraction_time': datetime.now().isoformat()
    }
    
    logging.info(f"✓ Extracted {extracted_data['row_count']} records from S3")
    
    context['ti'].xcom_push(key='s3_data', value=extracted_data)
    
    return extracted_data['row_count']


def extract_from_api(**context):
    """Extract data dari External API"""
    logging.info("📥 EXTRACT: Fetching data from External API...")
    
    # Simulasi API call
    extracted_data = {
        'source': 'external_api',
        'endpoint': 'https://api.openai.com/v1/usage',
        'records': [
            {'date': '2025-11-12', 'total_tokens': 125000, 'total_requests': 450},
            {'date': '2025-11-11', 'total_tokens': 118000, 'total_requests': 420},
            {'date': '2025-11-10', 'total_tokens': 132000, 'total_requests': 480},
        ],
        'row_count': 3,
        'extraction_time': datetime.now().isoformat()
    }
    
    logging.info(f"✓ Extracted {extracted_data['row_count']} records from API")
    
    context['ti'].xcom_push(key='api_data', value=extracted_data)
    
    return extracted_data['row_count']


# ==================== TRANSFORM FUNCTIONS ====================

def validate_extracted_data(**context):
    """Validate data yang telah di-extract"""
    logging.info("🔍 TRANSFORM: Validating extracted data...")
    
    ti = context['ti']
    
    # Pull data dari semua extract tasks
    postgresql_data = ti.xcom_pull(task_ids='extract_group.extract_postgresql', key='postgresql_data')
    s3_data = ti.xcom_pull(task_ids='extract_group.extract_s3', key='s3_data')
    api_data = ti.xcom_pull(task_ids='extract_group.extract_api', key='api_data')
    
    validation_results = {
        'postgresql_valid': postgresql_data is not None and postgresql_data['row_count'] > 0,
        's3_valid': s3_data is not None and s3_data['row_count'] > 0,
        'api_valid': api_data is not None and api_data['row_count'] > 0,
    }
    
    all_valid = all(validation_results.values())
    
    logging.info(f"Validation Results: {validation_results}")
    logging.info(f"All data sources valid: {all_valid}")
    
    context['ti'].xcom_push(key='validation_results', value=validation_results)
    
    return all_valid


def clean_and_deduplicate(**context):
    """Clean dan deduplicate data"""
    logging.info("🧹 TRANSFORM: Cleaning and deduplicating data...")
    
    ti = context['ti']
    
    # Pull data
    postgresql_data = ti.xcom_pull(task_ids='extract_group.extract_postgresql', key='postgresql_data')
    s3_data = ti.xcom_pull(task_ids='extract_group.extract_s3', key='s3_data')
    
    # Simulasi cleaning
    cleaned_stats = {
        'records_before': postgresql_data['row_count'] + s3_data['row_count'],
        'duplicates_removed': 2,
        'null_values_handled': 3,
        'records_after': postgresql_data['row_count'] + s3_data['row_count'] - 2,
    }
    
    logging.info(f"Cleaning Statistics: {cleaned_stats}")
    
    context['ti'].xcom_push(key='cleaned_stats', value=cleaned_stats)
    
    return cleaned_stats


def transform_and_enrich(**context):
    """Transform dan enrich data dengan business logic"""
    logging.info("⚙️ TRANSFORM: Transforming and enriching data...")
    
    ti = context['ti']
    
    # Pull cleaned data stats
    cleaned_stats = ti.xcom_pull(task_ids='transform_group.clean_and_deduplicate', key='cleaned_stats')
    
    # Simulasi transformations
    transformations_applied = [
        'Convert timestamps to UTC',
        'Calculate token usage per user',
        'Add model performance metrics',
        'Generate user activity scores',
        'Create aggregated daily summaries',
        'Add data quality flags',
    ]
    
    transformed_data = {
        'records_transformed': cleaned_stats['records_after'],
        'transformations': transformations_applied,
        'enrichment_fields_added': ['activity_score', 'quality_flag', 'category'],
        'transform_time': datetime.now().isoformat()
    }
    
    logging.info(f"Transformations applied: {len(transformations_applied)}")
    logging.info(f"Records transformed: {transformed_data['records_transformed']}")
    
    context['ti'].xcom_push(key='transformed_data', value=transformed_data)
    
    return transformed_data


def create_aggregations(**context):
    """Create aggregated tables untuk analytics"""
    logging.info("📊 TRANSFORM: Creating aggregations...")
    
    aggregations = {
        'daily_usage_summary': {
            'records': 30,
            'metrics': ['total_tokens', 'total_requests', 'unique_users', 'avg_response_time']
        },
        'model_performance_summary': {
            'records': 5,
            'metrics': ['model_name', 'total_calls', 'success_rate', 'avg_response_time']
        },
        'user_activity_summary': {
            'records': 150,
            'metrics': ['user_id', 'total_tokens', 'active_days', 'preferred_model']
        }
    }
    
    logging.info(f"Created {len(aggregations)} aggregation tables")
    
    for table_name, info in aggregations.items():
        logging.info(f"  ✓ {table_name}: {info['records']} records")
    
    context['ti'].xcom_push(key='aggregations', value=aggregations)
    
    return aggregations


# ==================== LOAD FUNCTIONS ====================

def check_warehouse_connection(**context):
    """Check koneksi ke Data Warehouse"""
    logging.info("🔌 LOAD: Checking Data Warehouse connection...")
    
    # Simulasi connection check
    connection_status = {
        'warehouse': 'OpenAI Data Warehouse',
        'host': 'dw.openai.internal',
        'status': 'connected',
        'response_time_ms': 45,
        'available_space_gb': 2500
    }
    
    logging.info(f"✓ Data Warehouse connection successful: {connection_status['status']}")
    
    context['ti'].xcom_push(key='warehouse_connection', value=connection_status)
    
    return True


def load_to_staging(**context):
    """Load data ke staging tables"""
    logging.info("📤 LOAD: Loading data to staging tables...")
    
    ti = context['ti']
    transformed_data = ti.xcom_pull(task_ids='transform_group.transform_and_enrich', key='transformed_data')
    
    staging_load = {
        'staging_table': 'stg_openai_usage',
        'records_loaded': transformed_data['records_transformed'],
        'load_method': 'TRUNCATE_INSERT',
        'load_time': datetime.now().isoformat()
    }
    
    logging.info(f"✓ Loaded {staging_load['records_loaded']} records to staging")
    
    context['ti'].xcom_push(key='staging_load', value=staging_load)
    
    return staging_load['records_loaded']


def load_to_dimension_tables(**context):
    """Load data ke dimension tables"""
    logging.info("📤 LOAD: Loading data to dimension tables...")
    
    dimension_loads = {
        'dim_users': {'records': 150, 'method': 'SCD_TYPE_2'},
        'dim_models': {'records': 5, 'method': 'SCD_TYPE_1'},
        'dim_date': {'records': 365, 'method': 'INCREMENTAL'},
        'dim_geography': {'records': 50, 'method': 'SCD_TYPE_1'},
    }
    
    total_records = sum([d['records'] for d in dimension_loads.values()])
    
    logging.info(f"✓ Loaded {total_records} records across {len(dimension_loads)} dimension tables")
    
    for table, info in dimension_loads.items():
        logging.info(f"  ✓ {table}: {info['records']} records ({info['method']})")
    
    context['ti'].xcom_push(key='dimension_loads', value=dimension_loads)
    
    return total_records


def load_to_fact_tables(**context):
    """Load data ke fact tables"""
    logging.info("📤 LOAD: Loading data to fact tables...")
    
    ti = context['ti']
    staging_load = ti.xcom_pull(task_ids='load_group.load_to_staging', key='staging_load')
    aggregations = ti.xcom_pull(task_ids='transform_group.create_aggregations', key='aggregations')
    
    fact_loads = {
        'fact_api_usage': {
            'records': staging_load['records_loaded'],
            'method': 'INCREMENTAL',
            'partitioned_by': 'date'
        },
        'fact_daily_summary': {
            'records': aggregations['daily_usage_summary']['records'],
            'method': 'INCREMENTAL',
            'partitioned_by': 'date'
        },
        'fact_model_metrics': {
            'records': aggregations['model_performance_summary']['records'],
            'method': 'REPLACE',
            'partitioned_by': 'date'
        }
    }
    
    total_records = sum([f['records'] for f in fact_loads.values()])
    
    logging.info(f"✓ Loaded {total_records} records across {len(fact_loads)} fact tables")
    
    for table, info in fact_loads.items():
        logging.info(f"  ✓ {table}: {info['records']} records ({info['method']})")
    
    context['ti'].xcom_push(key='fact_loads', value=fact_loads)
    
    return total_records


def update_data_catalog(**context):
    """Update data catalog dengan metadata"""
    logging.info("📚 LOAD: Updating data catalog...")
    
    ti = context['ti']
    # Use logical_date instead of execution_date (Airflow 2.2+)
    logical_date = context.get('logical_date') or context.get('execution_date', datetime.now())
    
    catalog_updates = {
        'catalog': 'OpenAI Data Catalog',
        'updated_tables': 8,
        'metadata_updated': [
            'last_updated_timestamp',
            'row_count',
            'data_quality_score',
            'lineage_information'
        ],
        'execution_date': logical_date.isoformat()
    }
    
    logging.info(f"✓ Updated {catalog_updates['updated_tables']} tables in data catalog")
    
    return catalog_updates


# ==================== MONITORING & REPORTING ====================

def run_data_quality_tests(**context):
    """Run data quality tests pada loaded data"""
    logging.info("✅ Running data quality tests...")
    
    quality_tests = {
        'completeness_test': {'status': 'PASSED', 'score': 98.5},
        'uniqueness_test': {'status': 'PASSED', 'score': 99.2},
        'consistency_test': {'status': 'PASSED', 'score': 97.8},
        'accuracy_test': {'status': 'PASSED', 'score': 96.5},
        'timeliness_test': {'status': 'PASSED', 'score': 99.0},
    }
    
    all_passed = all([test['status'] == 'PASSED' for test in quality_tests.values()])
    avg_score = sum([test['score'] for test in quality_tests.values()]) / len(quality_tests)
    
    logging.info(f"Data Quality Tests: {len(quality_tests)} tests")
    logging.info(f"All tests passed: {all_passed}")
    logging.info(f"Average quality score: {avg_score:.2f}%")
    
    for test_name, result in quality_tests.items():
        logging.info(f"  ✓ {test_name}: {result['status']} ({result['score']}%)")
    
    context['ti'].xcom_push(key='quality_tests', value=quality_tests)
    
    return all_passed


def generate_etl_report(**context):
    """Generate comprehensive ETL report"""
    logging.info("📊 Generating ETL report...")
    
    ti = context['ti']
    # Use logical_date instead of execution_date (Airflow 2.2+)
    logical_date = context.get('logical_date') or context.get('execution_date', datetime.now())
    
    # Pull all metrics
    postgresql_data = ti.xcom_pull(task_ids='extract_group.extract_postgresql', key='postgresql_data')
    s3_data = ti.xcom_pull(task_ids='extract_group.extract_s3', key='s3_data')
    api_data = ti.xcom_pull(task_ids='extract_group.extract_api', key='api_data')
    cleaned_stats = ti.xcom_pull(task_ids='transform_group.clean_and_deduplicate', key='cleaned_stats')
    transformed_data = ti.xcom_pull(task_ids='transform_group.transform_and_enrich', key='transformed_data')
    fact_loads = ti.xcom_pull(task_ids='load_group.load_to_fact_tables', key='fact_loads')
    quality_tests = ti.xcom_pull(task_ids='data_quality_tests', key='quality_tests')
    
    report = f"""
    ================================================================================
                          OpenAI ETL Pipeline Execution Report
    ================================================================================
    
    Execution Date: {logical_date}
    Pipeline: Data Warehouse ETL
    Status: ✓ COMPLETED SUCCESSFULLY
    
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    EXTRACT Phase Summary
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    
    PostgreSQL:     {postgresql_data['row_count'] if postgresql_data else 0} records extracted
    S3 Bucket:      {s3_data['row_count'] if s3_data else 0} records extracted
    External API:   {api_data['row_count'] if api_data else 0} records extracted
    ───────────────────────────────────────────────────────────────────────────────
    Total Extracted: {(postgresql_data['row_count'] if postgresql_data else 0) + (s3_data['row_count'] if s3_data else 0) + (api_data['row_count'] if api_data else 0)} records
    
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    TRANSFORM Phase Summary
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    
    Records Before Cleaning:  {cleaned_stats['records_before'] if cleaned_stats else 0}
    Duplicates Removed:       {cleaned_stats['duplicates_removed'] if cleaned_stats else 0}
    Null Values Handled:      {cleaned_stats['null_values_handled'] if cleaned_stats else 0}
    Records After Cleaning:   {cleaned_stats['records_after'] if cleaned_stats else 0}
    
    Transformations Applied:  {len(transformed_data['transformations']) if transformed_data else 0}
    Enrichment Fields Added:  {len(transformed_data['enrichment_fields_added']) if transformed_data else 0}
    
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    LOAD Phase Summary
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    
    Dimension Tables:  4 tables updated
    Fact Tables:       {len(fact_loads) if fact_loads else 0} tables updated
    Total Records Loaded: {sum([f['records'] for f in fact_loads.values()]) if fact_loads else 0}
    
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    DATA QUALITY Summary
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    
    Quality Tests Run: {len(quality_tests) if quality_tests else 0}
    Tests Passed: {sum([1 for t in quality_tests.values() if t['status'] == 'PASSED']) if quality_tests else 0}
    Average Score: {sum([t['score'] for t in quality_tests.values()]) / len(quality_tests) if quality_tests else 0:.2f}%
    
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    
    Pipeline completed successfully at {datetime.now().isoformat()}
    
    ================================================================================
    """
    
    logging.info(report)
    
    context['ti'].xcom_push(key='etl_report', value=report)
    
    return "ETL report generated successfully"


# ==================== DAG DEFINITION ====================

with DAG(
    'openai_etl_datawarehouse',
    default_args=default_args,
    description='Complete ETL pipeline for OpenAI Data Warehouse',
    schedule='0 2 * * *',  # Run at 2 AM daily
    catchup=False,
    max_active_runs=1,
    tags=['openai', 'etl', 'datawarehouse', 'production'],
) as dag:
    
    # Start
    start = EmptyOperator(
        task_id='start_etl_pipeline',
    )
    
    # ==================== EXTRACT TASK GROUP ====================
    with TaskGroup('extract_group', tooltip='Extract data from multiple sources') as extract_group:
        
        extract_postgresql = PythonOperator(
            task_id='extract_postgresql',
            python_callable=extract_from_postgresql,
        )
        
        extract_s3 = PythonOperator(
            task_id='extract_s3',
            python_callable=extract_from_s3,
        )
        
        extract_api = PythonOperator(
            task_id='extract_api',
            python_callable=extract_from_api,
        )
        
        # All extracts run in parallel
        [extract_postgresql, extract_s3, extract_api]
    
    # ==================== TRANSFORM TASK GROUP ====================
    with TaskGroup('transform_group', tooltip='Transform and clean data') as transform_group:
        
        validate_data = PythonOperator(
            task_id='validate_extracted_data',
            python_callable=validate_extracted_data,
        )
        
        clean_data = PythonOperator(
            task_id='clean_and_deduplicate',
            python_callable=clean_and_deduplicate,
        )
        
        transform_data = PythonOperator(
            task_id='transform_and_enrich',
            python_callable=transform_and_enrich,
        )
        
        aggregate_data = PythonOperator(
            task_id='create_aggregations',
            python_callable=create_aggregations,
        )
        
        # Transform flow
        validate_data >> clean_data >> transform_data >> aggregate_data
    
    # ==================== LOAD TASK GROUP ====================
    with TaskGroup('load_group', tooltip='Load data to Data Warehouse') as load_group:
        
        check_warehouse = PythonOperator(
            task_id='check_warehouse_connection',
            python_callable=check_warehouse_connection,
        )
        
        load_staging = PythonOperator(
            task_id='load_to_staging',
            python_callable=load_to_staging,
        )
        
        load_dimensions = PythonOperator(
            task_id='load_to_dimension_tables',
            python_callable=load_to_dimension_tables,
        )
        
        load_facts = PythonOperator(
            task_id='load_to_fact_tables',
            python_callable=load_to_fact_tables,
        )
        
        update_catalog = PythonOperator(
            task_id='update_data_catalog',
            python_callable=update_data_catalog,
        )
        
        # Load flow
        check_warehouse >> load_staging >> [load_dimensions, load_facts] >> update_catalog
    
    # ==================== POST-LOAD TASKS ====================
    
    quality_tests = PythonOperator(
        task_id='data_quality_tests',
        python_callable=run_data_quality_tests,
    )
    
    generate_report = PythonOperator(
        task_id='generate_etl_report',
        python_callable=generate_etl_report,
    )
    
    send_success_notification = BashOperator(
        task_id='send_success_notification',
        bash_command='echo "✓ ETL Pipeline completed successfully! Notification sent to data-warehouse@openai.com"',
    )
    
    # End
    end = EmptyOperator(
        task_id='end_etl_pipeline',
        trigger_rule=TriggerRule.ALL_DONE,
    )
    
    # ==================== DAG FLOW ====================
    # Start -> Extract (parallel) -> Transform (sequential) -> Load (mixed) -> Quality Tests -> Report -> Notify -> End
    
    start >> extract_group >> transform_group >> load_group >> quality_tests >> generate_report >> send_success_notification >> end
