import json
from kafka import KafkaConsumer
from hdfs import InsecureClient

client = InsecureClient("http://namenode:9870", user="root")
consumer = KafkaConsumer("weather_transformed", bootstrap_servers="kafka:9092", auto_offset_reset="earliest")

alertes = {}

for message in consumer:
    alerte = json.loads(message.value)
    if not alerte.get("city"):
        continue
    chemin = "/hdfs-data/" + alerte["country"] + "/" + alerte["city"] + "/alerts.json"
    alertes.setdefault(chemin, []).append(json.dumps(alerte))
    client.write(chemin, data="\n".join(alertes[chemin]) + "\n", overwrite=True, replication=1, encoding="utf-8")
    print("écrit :", chemin, flush=True)
