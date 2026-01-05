from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging

# Mocking libraries if not available in the default Airflow image
try:
    from clickhouse_driver import Client
    import numpy as np
    from sklearn.cluster import KMeans
except ImportError:
    Client = None
    np = None
    KMeans = None

def retrain_model():
    if not Client:
        logging.warning("ClickHouse driver or Sklearn not found. Skipping retraining.")
        return

    logging.info("Connecting to ClickHouse...")
    # Connect to ClickHouse (service name 'clickhouse')
    # Note: Ensure the airflow-worker/scheduler can resolve 'clickhouse' and has the driver installed.
    # In docker-compose, we use the default image, so these might be missing without customization.
    try:
        client = Client(host='clickhouse')
        
        # Fetch last 1 hour of data
        query = "SELECT temperature, pressure, vibration FROM iot_metrics.readings WHERE timestamp > now() - INTERVAL 1 HOUR"
        data = client.execute(query)
        
        if not data:
            logging.info("No data found to retrain.")
            return

        logging.info(f"Retraining on {len(data)} records...")
        X = np.array(data)
        
        # Train K-Means
        kmeans = KMeans(n_clusters=2)
        kmeans.fit(X)
        
        logging.info(f"Model retrained. Centers: {kmeans.cluster_centers_}")
        # In a real scenario, save the model to a shared path
    except Exception as e:
        logging.error(f"Error during retraining: {e}")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'iot_model_retraining',
    default_args=default_args,
    description='Retrain anomaly detection model periodically',
    schedule_interval=timedelta(hours=24),
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    retrain_task = PythonOperator(
        task_id='retrain_kmeans_model',
        python_callable=retrain_model,
    )

    retrain_task

