import sys
import json
import time
import requests
from kafka import KafkaProducer

ville = sys.argv[1]
pays = sys.argv[2]

resultats = requests.get("https://geocoding-api.open-meteo.com/v1/search", params={
    "name": ville, "count": 10, "language": "en",
}).json()["results"]
lieu = [r for r in resultats if r["country"].lower() == pays.lower()][0]

producer = KafkaProducer(bootstrap_servers="kafka:9092", value_serializer=lambda v: json.dumps(v).encode("utf-8"))

while True:
    reponse = requests.get("https://api.open-meteo.com/v1/forecast", params={
        "latitude": lieu["latitude"],
        "longitude": lieu["longitude"],
        "current": "temperature_2m,wind_speed_10m,weather_code",
    }).json()

    message = {
        "city": ville,
        "country": pays,
        "latitude": lieu["latitude"],
        "longitude": lieu["longitude"],
        "time": reponse["current"]["time"],
        "temperature_2m": reponse["current"]["temperature_2m"],
        "wind_speed_10m": reponse["current"]["wind_speed_10m"],
        "weather_code": reponse["current"]["weather_code"],
    }
    producer.send("weather_stream", key=ville.encode("utf-8"), value=message)
    producer.flush()
    print(message, flush=True)
    time.sleep(60)
