import sys
import json
import time
import requests
from kafka import KafkaProducer

latitude = sys.argv[1]
longitude = sys.argv[2]

producer = KafkaProducer(bootstrap_servers="kafka:9092", value_serializer=lambda v: json.dumps(v).encode("utf-8"))

while True:
    reponse = requests.get("https://api.open-meteo.com/v1/forecast", params={
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,wind_speed_10m,weather_code",
    }).json()

    message = {
        "latitude": reponse["latitude"],
        "longitude": reponse["longitude"],
        "time": reponse["current"]["time"],
        "temperature_2m": reponse["current"]["temperature_2m"],
        "wind_speed_10m": reponse["current"]["wind_speed_10m"],
        "weather_code": reponse["current"]["weather_code"],
    }
    producer.send("weather_stream", message)
    producer.flush()
    print(message, flush=True)
    time.sleep(60)
