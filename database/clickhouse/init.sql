CREATE DATABASE IF NOT EXISTS iot_metrics;

USE iot_metrics;

CREATE TABLE IF NOT EXISTS readings (
    sensor_id String,
    timestamp DateTime,
    temperature Float32,
    pressure Float32,
    vibration Float32,
    is_anomaly UInt8 DEFAULT 0,
    anomaly_score Float32 DEFAULT 0.0
) ENGINE = MergeTree()
ORDER BY (sensor_id, timestamp);

