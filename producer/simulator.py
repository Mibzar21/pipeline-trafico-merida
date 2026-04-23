import json, time, random, os
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# Configuración de variables de entorno
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC        = os.getenv("KAFKA_TOPIC",  "traffic-events")
INTERVAL_SEC = 2 

# Ubicaciones reales de Mérida para que el mapa se vea profesional
INTERSECCIONES = [
    {"id": "it_01", "name": "Glorieta de la Paz", "lat": 21.0361, "lon": -89.5898},
    {"id": "it_02", "name": "Salida a Progreso", "lat": 21.0450, "lon": -89.6150},
    {"id": "it_03", "name": "Monumento a la Patria", "lat": 20.9892, "lon": -89.6166},
    {"id": "it_04", "name": "Periférico x Caucel", "lat": 21.0008, "lon": -89.6764},
    {"id": "it_05", "name": "Altabrisa", "lat": 21.0215, "lon": -89.5875},
]

def generate_traffic_event(interseccion: dict) -> dict:
    """Simula el flujo de autos y velocidad en una zona."""
    return {
        "source_id":   interseccion["id"],
        "source_name": interseccion["name"],
        "lat":         interseccion["lat"],
        "lon":         interseccion["lon"],
        "timestamp":   datetime.now(timezone.utc).isoformat(),
        "num_vehicles": random.randint(0, 100),  # Cantidad de autos
        "avg_speed":    random.uniform(5, 90),   # Velocidad en km/h
    }

def connect():
    """Establece conexión con Kafka con los serializadores correctos."""
    while True:
        try:
            # Se agregaron los serializers para evitar el AssertionError
            p = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks="all",
                retries=5
            )
            print(f"[PRODUCER] Conectado a Kafka exitosamente")
            return p
        except NoBrokersAvailable:
            print("[PRODUCER] Esperando a Kafka (asegúrate de que el contenedor de Kafka esté sano)...")
            time.sleep(5)

def main():
    producer = connect()
    print(f"[PRODUCER] Iniciando envío de datos al tópico: {TOPIC}")
    try:
        while True:
            for it in INTERSECCIONES:
                event = generate_traffic_event(it)
                # Ahora 'key' se envía correctamente como bytes gracias al serializer
                producer.send(TOPIC, key=it["id"], value=event)
                print(f" → Enviado: {it['name']} | {event['num_vehicles']} veh | {event['avg_speed']:.1f} km/h")
            
            producer.flush() # Asegura que los mensajes se envíen antes del sleep
            time.sleep(INTERVAL_SEC)
    except KeyboardInterrupt:
        print("[PRODUCER] Deteniendo simulador...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()