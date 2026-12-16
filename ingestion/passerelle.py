
import paho.mqtt.client as mqtt
from kafka import KafkaProducer

# Connexion au broker Kafka
producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9092"
)

def on_connect(client, userdata, flags, reason_code, properties):
    print("Connecté à MQTT, code :", reason_code)

    if reason_code == 0:
        client.subscribe("releves/#")

def on_subscribe(client, userdata, mid, reason_code_list, properties):
    print("Abonnement MQTT effectué :", reason_code_list)

def on_message(client, userdata, msg):
    print("Reçu de MQTT :", msg.topic, msg.payload[:60])

    key = msg.topic.split("/")[-1].encode()

    try:
        meta = producer.send(
            "releves",
            key=key,
            value=msg.payload
        ).get(timeout=10)

        print(
            "Transmis -> partition",
            meta.partition,
            "offset",
            meta.offset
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
    c.connect("127.0.0.1", 1883, 60)

    print("Passerelle en écoute...")
    c.loop_forever()

except KeyboardInterrupt:
    print("Arrêt de la passerelle...")

finally:
    c.disconnect()
    producer.flush()
    producer.close()
    print("Passerelle arrêtée.")
