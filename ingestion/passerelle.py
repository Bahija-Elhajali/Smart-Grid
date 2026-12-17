
import os
import paho.mqtt.client as mqtt
from kafka import KafkaProducer

# Configuration
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "releves/#")

KAFKA_SERVER = os.getenv(
    "KAFKA_SERVER", "127.0.0.1:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "releves"
)

# Connexion Kafka
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    acks="all"
)

def on_connect(client, userdata, flags, reason_code, properties):
    print("Connexion MQTT :", reason_code)

    if reason_code == 0:
        client.subscribe(MQTT_TOPIC, qos=1)

def on_subscribe(client, userdata, mid, reason_code_list, properties):
    print("Abonnement MQTT :", reason_code_list)

def on_message(client, userdata, msg):
    print("Message MQTT :", msg.topic, msg.payload[:60])

    key = msg.topic.split("/")[-1].encode()

    try:
        meta = producer.send(
            KAFKA_TOPIC,
            key=key,
            value=msg.payload
        ).get(timeout=10)

        print(
            "Transmis -> topic", meta.topic,
            "partition", meta.partition,
            "offset", meta.offset
        )

    except Exception as e:
        print("ERREUR Kafka :", repr(e))

c = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2
)

c.on_connect = on_connect
c.on_subscribe = on_subscribe
c.on_message = on_message

try:
    print("=" * 55)
    print("SMART GRID - PASSERELLE MQTT KAFKA")
    print("=" * 55)
    print("MQTT host    :", MQTT_HOST)
    print("MQTT port    :", MQTT_PORT)
    print("MQTT topic   :", MQTT_TOPIC)
    print("Kafka server :", KAFKA_SERVER)
    print("Kafka topic  :", KAFKA_TOPIC)
    print("=" * 55)

    c.connect(MQTT_HOST, MQTT_PORT, 60)

    print("Passerelle en ecoute...")
    c.loop_forever()

except KeyboardInterrupt:
    print("Arret de la passerelle...")

finally:
    c.disconnect()
    producer.flush()
    producer.close()
    print("Passerelle arretee.")
