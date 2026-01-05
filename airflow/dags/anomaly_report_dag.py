from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import csv
import logging
import os

# Mocking libraries if not available
try:
    from clickhouse_driver import Client
except ImportError:
    Client = None

REPORT_PATH = "/opt/airflow/dags/reports"

def generate_anomaly_report():
    if not Client:
        logging.warning("ClickHouse driver not found. Skipping report generation.")
        return

    # Ensure report directory exists
    if not os.path.exists(REPORT_PATH):
        os.makedirs(REPORT_PATH)

    filename = f"{REPORT_PATH}/anomaly_report_{datetime.now().strftime('%Y%m%d')}.csv"
    
    logging.info(f"Generating anomaly report: {filename}")
    
    try:
        client = Client(host='clickhouse')
        
        # Query anomalies from the last 24 hours
        # We query the 'readings' table as that's where 'is_anomaly' flag is stored (or wide_readings if we moved logic there, but spark writes to both currently)
        # Note: 'wide_readings' in current spark job doesn't have 'is_anomaly' column explicitly added in the StructType but logic might differ. 
        # The Spark job writes 'is_anomaly' to 'readings' table.
        query = """
            SELECT sensor_id, timestamp, temperature, vibration, anomaly_score 
            FROM iot_metrics.readings 
            WHERE is_anomaly = 1 AND timestamp > now() - INTERVAL 24 HOUR
            ORDER BY timestamp DESC
        """
        
        anomalies = client.execute(query)
        
        if not anomalies:
            logging.info("No anomalies found in the last 24 hours.")
            with open(filename, 'w') as f:
                f.write("No anomalies detected.")
            return

        # Write to CSV
        with open(filename, 'w', newline='') as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow(['Sensor ID', 'Timestamp', 'Temperature', 'Vibration', 'Score'])
            writer.writerows(anomalies)
            
        logging.info(f"Report generated successfully with {len(anomalies)} records.")
        
    except Exception as e:
        logging.error(f"Error generating report: {e}")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'iot_anomaly_daily_report',
    default_args=default_args,
    description='Generate daily CSV report of detected anomalies',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    report_task = PythonOperator(
        task_id='generate_daily_report',
        python_callable=generate_anomaly_report,
    )

    report_task

