import sys
from kafka import KafkaConsumer

topic = sys.argv[1]
consumer = KafkaConsumer(topic, bootstrap_servers="kafka:9092", auto_offset_reset="earliest")

for message in consumer:
    print(message.value.decode("utf-8"), flush=True)
