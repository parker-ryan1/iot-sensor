-- Create databases
CREATE DATABASE airflow;
CREATE DATABASE iot_db;

-- Connect to iot_db to create schema
\c iot_db;

CREATE TABLE IF NOT EXISTS sensors (
    sensor_id VARCHAR(50) PRIMARY KEY,
    type VARCHAR(20),
    location VARCHAR(50),
    installation_date DATE
);

CREATE TABLE IF NOT EXISTS alerts (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(50),
    timestamp TIMESTAMP,
    alert_type VARCHAR(50),
    value FLOAT,
    threshold FLOAT,
    description TEXT
);

-- Seed some initial sensor data
INSERT INTO sensors (sensor_id, type, location, installation_date) VALUES
('sensor_01', 'industrial', 'Zone A', '2023-01-01'),
('sensor_02', 'industrial', 'Zone A', '2023-01-15'),
('sensor_03', 'industrial', 'Zone B', '2023-02-01'),
('sensor_04', 'industrial', 'Zone C', '2023-03-01'),
('sensor_05', 'industrial', 'Zone C', '2023-03-10');

