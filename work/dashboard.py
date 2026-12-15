import json
import time
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from hdfs import InsecureClient

client = InsecureClient("http://namenode:9870", user="root")
villes = [("France", "Paris"), ("France", "Marseille"), ("Spain", "Madrid")]


def lire_json(chemin):
    if not client.status(chemin, strict=False):
        return []
    with client.read(chemin, encoding="utf-8") as f:
        return [json.loads(ligne) for ligne in f.read().splitlines()]


while True:
    alertes = []
    profils = []
    records = []
    anomalies = []
    for pays, ville in villes:
        dossier = "/hdfs-data/" + pays + "/" + ville
        alertes += lire_json(dossier + "/alerts.json")
        profils += lire_json(dossier + "/seasonal_profile_enriched/2024/profile.json")
        records += lire_json(dossier + "/weather_records/records.json")
        anomalies += lire_json(dossier + "/anomalies/" + time.strftime("%Y/%m") + "/anomalies.json")

    alertes = pd.DataFrame(alertes)
    alertes["event_time"] = pd.to_datetime(alertes["event_time"])
    fig, axes = plt.subplots(1, 2, figsize=(14, 4))
    for ville, groupe in alertes.groupby("city"):
        axes[0].plot(groupe["event_time"], groupe["temperature"], marker="o", label=ville)
        axes[1].plot(groupe["event_time"], groupe["windspeed"], marker="o", label=ville)
    axes[0].set_title("Température (°C)")
    axes[1].set_title("Vent (m/s)")
    axes[0].legend()
    axes[0].tick_params(axis="x", rotation=45)
    axes[1].tick_params(axis="x", rotation=45)
    fig.savefig("temps_reel.png", bbox_inches="tight")
    plt.close(fig)

    profils = pd.DataFrame(profils)
    fig, axes = plt.subplots(1, 2, figsize=(14, 4))
    for ville, groupe in profils.groupby("city"):
        axes[0].plot(groupe["month"], groupe["temp_mean"], marker="o", label=ville)
        axes[1].plot(groupe["month"], groupe["wind_mean"], marker="o", label=ville)
    axes[0].set_title("Température moyenne par mois (°C)")
    axes[1].set_title("Vent moyen par mois (m/s)")
    axes[0].legend()
    fig.savefig("profils.png", bbox_inches="tight")
    plt.close(fig)

    html = "<html><head><meta charset='utf-8'><meta http-equiv='refresh' content='60'></head><body>"
    html += "<h1>Tableau de bord météo</h1>"
    html += "<p>Mis à jour : " + time.strftime("%Y-%m-%d %H:%M:%S") + "</p>"
    html += "<h2>Temps réel</h2><img src='temps_reel.png'>"
    html += "<h2>Profils saisonniers</h2><img src='profils.png'>"
    html += "<h2>Records</h2>" + pd.DataFrame(records).to_html(index=False)
    html += "<h2>Anomalies</h2>" + pd.DataFrame(anomalies).to_html(index=False)
    html += "</body></html>"

    with open("dashboard.html", "w", encoding="utf-8") as f:
        f.write(html)
    print("dashboard.html mis à jour", flush=True)
    time.sleep(60)
