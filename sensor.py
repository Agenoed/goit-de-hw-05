from kafka import KafkaProducer
import json
import random
import time
import uuid

# Налаштування Producer 
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

sensor_id = str(uuid.uuid4())[:8] 
topic_name = "building_sensors_jamer"

print(f"--- Sensor {sensor_id} Started ---")

try:
    while True:
        # Генерую дані
        data = {
            "sensor_id": sensor_id,
            "timestamp": time.time(),
            "temperature": random.randint(25, 45), # 25-45 градусів
            "humidity": random.randint(15, 85)     # 15-85% вологості
        }
        
        producer.send(topic_name, value=data)
        producer.flush()
        
        print(f"Sent: Temp={data['temperature']}, Hum={data['humidity']}")
        time.sleep(2) 

except KeyboardInterrupt:
    print("Sensor stopped.")
    producer.close()