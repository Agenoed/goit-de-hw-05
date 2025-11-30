from kafka import KafkaConsumer
import json

topics = ["temperature_alerts_jamer", "humidity_alerts_jamer"]

consumer = KafkaConsumer(
    *topics,
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Alert Monitor System Active.")
print("-" * 30)

try:
    for message in consumer:
        alert = message.value
        print(f"\n[{message.topic.upper()}]")
        print(f"Message: {alert['message']}")
        print(f"Sensor ID: {alert['sensor_id']}")
        print(f"Value: {alert['value']}")
        print("-" * 30)

except KeyboardInterrupt:
    print("Monitor stopped.")