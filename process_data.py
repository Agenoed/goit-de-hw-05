from kafka import KafkaConsumer, KafkaProducer
import json

# Топіки
input_topic = "building_sensors_jamer"
temp_alert_topic = "temperature_alerts_jamer"
hum_alert_topic = "humidity_alerts_jamer"

# Consumer читає сенсори
consumer = KafkaConsumer(
    input_topic,
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Producer відправляє алерти
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print("Processing System Started... Waiting for data.")

try:
    for message in consumer:
        data = message.value
        t = data['temperature']
        h = data['humidity']
        sensor_id = data['sensor_id']

        print(f"Processing: {data}")

        # Перевірка Температури (> 40)
        if t > 40:
            alert = {
                "sensor_id": sensor_id,
                "timestamp": data['timestamp'],
                "value": t,
                "message": "High Temperature Alert!"
            }
            producer.send(temp_alert_topic, value=alert)
            print(f"!!! TEMP ALERT SENT: {t}°C")

        # Перевірка Вологості (> 80 або < 20)
        if h > 80 or h < 20:
            alert = {
                "sensor_id": sensor_id,
                "timestamp": data['timestamp'],
                "value": h,
                "message": "Humidity Alert!"
            }
            producer.send(hum_alert_topic, value=alert)
            print(f"!!! HUMIDITY ALERT SENT: {h}%")

except KeyboardInterrupt:
    print("Stopped.")