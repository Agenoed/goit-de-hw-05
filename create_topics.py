from kafka.admin import KafkaAdminClient, NewTopic

admin_client = KafkaAdminClient(
    bootstrap_servers="localhost:9092", 
    client_id='admin_client'
)

# Визначаю топіки 
topics = [
    "building_sensors_jamer",
    "temperature_alerts_jamer",
    "humidity_alerts_jamer"
]

# Формую список об'єктів для створення
new_topics = [
    NewTopic(name=name, num_partitions=1, replication_factor=1) 
    for name in topics
]

# Створюю
try:
    admin_client.create_topics(new_topics=new_topics, validate_only=False)
    print("Topics created successfully.")
except Exception as e:
    print(f"Warning (might already exist): {e}")

# Перевіряю список
print("\nCurrent topics list:")
for t in admin_client.list_topics():
    if "jamer" in t:
        print(f"- {t}")

admin_client.close()