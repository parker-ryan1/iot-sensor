import json
import time
import random
import os
from datetime import datetime
from kafka import KafkaProducer
import numpy as np

# Configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:29093')
TOPIC = 'sensor_readings'
SENSOR_IDS = ['sensor_01', 'sensor_02', 'sensor_03', 'sensor_04', 'sensor_05']

def create_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda x: json.dumps(x).encode('utf-8')
            )
            print(f"Connected to Kafka at {KAFKA_BROKER}")
            return producer
        except Exception as e:
            print(f"Failed to connect to Kafka: {e}. Retrying in 5 seconds...")
            time.sleep(5)

def generate_sensor_data(sensor_id):
    # Base values
    temp_base = 25.0
    pressure_base = 101.3
    vibration_base = 0.05

    # Random noise
    temp = np.random.normal(temp_base, 0.5)
    pressure = np.random.normal(pressure_base, 0.2)
    vibration = np.random.normal(vibration_base, 0.01)

    # Anomaly injection (10% chance)
    if random.random() < 0.1:
        anomaly_type = random.choice(['spike', 'drift'])
        if anomaly_type == 'spike':
            temp += random.choice([10, -10])
            pressure += random.choice([5, -5])
        elif anomaly_type == 'drift':
            vibration += 0.5  # Significant vibration increase

    data = {
        'sensor_id': sensor_id,
        'timestamp': datetime.utcnow().isoformat(),
        'temperature': round(float(temp), 2),
        'pressure': round(float(pressure), 2),
        'vibration': round(float(vibration), 4)
    }
    
    # Add 100 extra columns
    for i in range(100):
        data[f'col_{i}'] = round(random.random(), 4)
        
    return data

if __name__ == "__main__":
    producer = create_producer()
    
    print("Starting data generation...")
    try:
        while True:
            for sid in SENSOR_IDS:
                data = generate_sensor_data(sid)
                producer.send(TOPIC, value=data)
                # print(f"Sent: {data}") # Uncomment for verbose logging
            
            producer.flush()
            time.sleep(1) # 1 second interval between batches
    except KeyboardInterrupt:
        print("Stopping generator...")
        producer.close()

