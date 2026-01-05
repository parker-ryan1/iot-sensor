import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, stddev, abs as sql_abs, current_timestamp, when, lit
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
TOPIC = 'sensor_readings'
CLICKHOUSE_URL = "jdbc:clickhouse://clickhouse:8123/iot_metrics"
POSTGRES_URL = "jdbc:postgresql://postgres:5432/iot_db"
MONGO_URI = "mongodb://mongo:27017/iot_logs.anomalies"

def main():
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("IoTAnomalyDetector") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Define Schema (Wide)
    # Start with base fields
    fields = [
        StructField("sensor_id", StringType()),
        StructField("timestamp", StringType()), 
        StructField("temperature", FloatType()),
        StructField("pressure", FloatType()),
        StructField("vibration", FloatType())
    ]
    # Add 100 extra columns
    for i in range(100):
        fields.append(StructField(f"col_{i}", FloatType()))
        
    schema = StructType(fields)

    # Read from Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parse JSON
    parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
    
    # Convert timestamp string to TimestampType
    parsed_df = parsed_df.withColumn("timestamp", col("timestamp").cast(TimestampType()))

    # --- Anomaly Detection (Statistical: Z-Score) ---
    # Note: We'll stick to temp/vibration for anomaly detection logic for now
    
    # Simple Threshold Logic for Real-time Alerting
    processed_df = parsed_df.withColumn("is_anomaly", 
        when((col("temperature") > 40) | (col("vibration") > 0.1), 1).otherwise(0)
    ).withColumn("anomaly_score", 
        (sql_abs(col("temperature") - 25.0) / 0.5) + (sql_abs(col("vibration") - 0.05) / 0.01)
    )

    # --- Sinks ---

    # 1. Write to ClickHouse (Wide Table)
    def write_to_clickhouse(batch_df, batch_id):
        # We need to map the dataframe columns to the wide table in ClickHouse
        # The schema mostly matches, but we have extra calculated columns in batch_df
        # We should select only the columns that exist in the target table 'wide_readings'
        
        # Base columns + 100 cols
        cols_to_select = ["sensor_id", "timestamp"] + [f"col_{i}" for i in range(100)]
        
        # Filter for existing columns
        out_df = batch_df.select(*cols_to_select)
        
        out_df.write \
            .format("jdbc") \
            .option("url", CLICKHOUSE_URL) \
            .option("dbtable", "wide_readings") \
            .option("user", "default") \
            .option("password", "") \
            .option("driver", "com.clickhouse.jdbc.ClickHouseDriver") \
            .option("ssl", "false") \
            .mode("append") \
            .save()

        # Also write basic stats to the original 'readings' table if needed?
        # The user asked for "more like 100 columns of different table", so we focus on 'wide_readings'.
        # We can keep writing to 'readings' as well to not break the dashboard immediately, 
        # or we assume the user will update the dashboard to use the new table. 
        # For safety, let's write to the original table too (subset of cols).
        
        try:
            readings_df = batch_df.select("sensor_id", "timestamp", "temperature", "pressure", "vibration", "is_anomaly", "anomaly_score")
            readings_df.write \
                .format("jdbc") \
                .option("url", CLICKHOUSE_URL) \
                .option("dbtable", "readings") \
                .option("user", "default") \
                .option("password", "") \
                .option("driver", "com.clickhouse.jdbc.ClickHouseDriver") \
                .option("ssl", "false") \
                .mode("append") \
                .save()
        except Exception as e:
            print(f"Error writing to readings table: {e}")

    # 2. Write Alerts to Postgres
    def write_alerts_to_postgres(batch_df, batch_id):
        alerts = batch_df.filter(col("is_anomaly") == 1)
        if alerts.count() > 0:
            alerts_formatted = alerts.select(
                col("sensor_id"),
                col("timestamp"),
                col("temperature").alias("value"),
                lit("threshold_breach").alias("alert_type"),
                lit(40.0).alias("threshold"),
                lit("Temperature or Vibration exceeded safety limits").alias("description")
            )
            
            alerts_formatted.write \
                .format("jdbc") \
                .option("url", POSTGRES_URL) \
                .option("dbtable", "alerts") \
                .option("user", "admin") \
                .option("password", "password") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()

    # Query 1: ClickHouse
    query_ch = processed_df.writeStream \
        .foreachBatch(write_to_clickhouse) \
        .outputMode("append") \
        .trigger(processingTime="5 seconds") \
        .start()

    # Query 2: Postgres Alerts
    query_pg = processed_df.writeStream \
        .foreachBatch(write_alerts_to_postgres) \
        .outputMode("append") \
        .trigger(processingTime="10 seconds") \
        .start()

    query_ch.awaitTermination()
    query_pg.awaitTermination()

if __name__ == "__main__":
    main()
