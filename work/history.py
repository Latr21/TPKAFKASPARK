import sys
import json
import requests
from kafka import KafkaProducer
from hdfs import InsecureClient

ville = sys.argv[1]
pays = sys.argv[2]

resultats = requests.get("https://geocoding-api.open-meteo.com/v1/search", params={
    "name": ville, "count": 10, "language": "en",
}).json()["results"]
lieu = [r for r in resultats if r["country"].lower() == pays.lower()][0]

reponse = requests.get("https://archive-api.open-meteo.com/v1/archive", params={
    "latitude": lieu["latitude"],
    "longitude": lieu["longitude"],
    "start_date": "2015-01-01",
    "end_date": "2024-12-31",
    "hourly": "temperature_2m,wind_speed_10m,wind_gusts_10m,precipitation,weather_code",
}).json()

heures = reponse["hourly"]
producer = KafkaProducer(bootstrap_servers="kafka:9092", value_serializer=lambda v: json.dumps(v).encode("utf-8"))
lignes = []

for i in range(len(heures["time"])):
    mesure = {
        "city": ville,
        "country": pays,
        "time": heures["time"][i],
        "temperature_2m": heures["temperature_2m"][i],
        "wind_speed_10m": heures["wind_speed_10m"][i],
        "wind_gusts_10m": heures["wind_gusts_10m"][i],
        "precipitation": heures["precipitation"][i],
        "weather_code": heures["weather_code"][i],
    }
    producer.send("weather_history_raw", mesure)
    lignes.append(json.dumps(mesure))
producer.flush()

client = InsecureClient("http://namenode:9870", user="root")
chemin = "/hdfs-data/" + pays + "/" + ville + "/weather_history_raw/weather_history_raw.json"
client.write(chemin, data="\n".join(lignes) + "\n", overwrite=True, replication=1, encoding="utf-8")
print(ville, ":", len(lignes), "mesures ->", chemin)
