import os
import pandas as pd
import json
import time
import random
import sys
import hashlib
from pathlib import Path
import paho.mqtt.client as mqtt


# ============================================================
# CONFIGURATION
# ============================================================
ANOMALY_RATE = float(os.getenv("ANOMALY_RATE", "0.002"))
BASE_DIR = Path(__file__).resolve().parents[1]
DATA_FILE = BASE_DIR / "data" / "household_power_consumption.txt"

BROKER = os.getenv("MQTT_HOST", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))

DELAI = float(sys.argv[1]) if len(sys.argv) > 1 else 0.5
NB_COMPTEURS = 20
MAX_RELEVES = int(sys.argv[2]) if len(sys.argv) > 2 else 0

TOPIC_BASE = "releves"


# ============================================================
# CONNEXION MQTT
# ============================================================

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("MQTT : connexion réussie")
    else:
        print(f"MQTT : échec de connexion, code={reason_code}")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    print(f"MQTT : déconnexion (code={reason_code})")


client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id="smartgrid_simulateur_integration"
)

client.on_connect = on_connect
client.on_disconnect = on_disconnect


# ============================================================
# CHARGEMENT DU DATASET
# ============================================================

def charger_dataset():

    if not DATA_FILE.exists():
        raise FileNotFoundError(
            f"Dataset introuvable : {DATA_FILE}"
        )

    print("Chargement du dataset...")

    df = pd.read_csv(
        DATA_FILE,
        sep=";",
        na_values="?",
        nrows=200000
    )

    df.dropna(inplace=True)

    # Conserver une mesure toutes les 30 lignes
    df = df.iloc[::30].reset_index(drop=True)

    print(f"Nombre de lignes après nettoyage : {len(df)}")

    return df


# ============================================================
# GENERATION D'UNE MESURE
# ============================================================

def generer_mesure(m, row):

    date_heure = f"{row['Date']} {row['Time']}"

    # Graine déterministe : compteur + date + heure
    identifiant = f"{m}|{row['Date']}|{row['Time']}"

    seed = int(
        hashlib.sha256(
            identifiant.encode("utf-8")
        ).hexdigest()[:16],
        16
    )

    rng = random.Random(seed)

    # Puissance active avec une variation déterministe
    puissance_base = float(row["Global_active_power"])

    puissance = puissance_base * rng.uniform(0.9, 1.1)

    anomalie = 0

    # Génération déterministe des anomalies
    if rng.random() < ANOMALY_RATE:
        puissance *= 5
        anomalie = 1

    voltage = float(row["Voltage"])
    intensity = float(row["Global_intensity"])

    payload = {
        "meter_id": m,
        "revision": 1,
        "quartier": f"Q{int(m[1:]) % 4 + 1}",
        "timestamp": date_heure,
        "active_power": round(puissance, 3),
        "voltage": round(voltage, 2),
        "intensity": round(intensity, 2),
        "is_anomaly": anomalie
    }

    return payload


# ============================================================
# PUBLICATION MQTT
# ============================================================

def publier_mesures(df):

    total = 0

    print("Connexion au broker MQTT...")

    client.connect(BROKER, PORT, keepalive=60)
    client.loop_start()

    time.sleep(1)

    try:
        for index, row in df.iterrows():

            for i in range(1, NB_COMPTEURS + 1):

                meter_id = f"M{i:03d}"

                mesure = generer_mesure(meter_id, row)

                topic = f"{TOPIC_BASE}/{meter_id}"

                message = json.dumps(mesure)

                info = client.publish(
                    topic,
                    message,
                    qos=1
                )

                info.wait_for_publish()

                if info.rc != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(
                        f"Erreur publication MQTT : {topic}"
                    )

                total += 1

                if total % 200 == 0:
                    print(f"Mesures publiées : {total}")

                if MAX_RELEVES > 0 and total >= MAX_RELEVES:
                    print("Limite de mesures atteinte.")
                    return total

            if DELAI > 0:
                time.sleep(DELAI)

    finally:
        client.loop_stop()
        client.disconnect()

    return total


# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main():

    print("=" * 55)
    print("       SMART GRID - SIMULATEUR D'INTEGRATION")
    print("=" * 55)

    print(f"Délai : {DELAI} seconde(s)")
    print(f"Nombre de compteurs : {NB_COMPTEURS}")
    print(f"Maximum de mesures : {MAX_RELEVES or 'Illimité'}")

    try:
        df = charger_dataset()

        total = publier_mesures(df)

        print("=" * 55)
        print("SIMULATION TERMINEE")
        print(f"Total des mesures publiées : {total}")
        print("=" * 55)

    except KeyboardInterrupt:
        print("\nSimulation interrompue par l'utilisateur.")

    except Exception as e:
        print(f"\nERREUR : {e}")
        raise


if __name__ == "__main__":
    main()
