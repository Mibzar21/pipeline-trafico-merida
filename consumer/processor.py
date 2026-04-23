import json, os, time
from datetime import datetime, timezone
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

# Configuración (Asegúrate que coincidan con docker-compose)
KAFKA_BROKER  = os.getenv("KAFKA_BROKER",  "kafka:9092")
TOPIC         = os.getenv("KAFKA_TOPIC",   "traffic-events")
INFLUX_URL    = os.getenv("INFLUX_URL",    "http://influxdb:8086")
INFLUX_TOKEN  = os.getenv("INFLUX_TOKEN",  "admin-token-merida")
INFLUX_ORG    = os.getenv("INFLUX_ORG",    "upy")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "traffic_db")

def validate(event: dict) -> bool:
    required = ["source_id", "avg_speed", "num_vehicles", "lat", "lon"]
    return all(k in event for k in required)

def transform(event: dict) -> dict:
    speed = event["avg_speed"]
    if speed < 20:
        event["congestion_level"] = "alto"
        event["needs_alert"] = 1 # Usamos int (0 o 1) para InfluxDB
    elif speed < 50:
        event["congestion_level"] = "medio"
        event["needs_alert"] = 0
    else:
        event["congestion_level"] = "bajo"
        event["needs_alert"] = 0
    return event

def to_influx_point(event: dict) -> Point:
    # Agregamos .field("alert") como entero para facilitar visualización
    return (
        Point("traffic_measurement")
        .tag("source_id",   event["source_id"])
        .tag("source_name", event["source_name"])
        .tag("congestion",  event["congestion_level"])
        .field("speed",     float(event["avg_speed"]))
        .field("vehicles",  int(event["num_vehicles"]))
        .field("lat",       float(event["lat"]))
        .field("lon",       float(event["lon"]))
        .field("alert",     int(event["needs_alert"]))
        .time(datetime.now(timezone.utc), WritePrecision.NS)
    )

def connect_kafka():
    while True:
        try:
            # Agregamos auto_offset_reset para no perder mensajes iniciales
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda m: json.loads(m.decode()),
                group_id="merida-processor-group",
                auto_offset_reset='earliest' 
            )
        except Exception as e:
            print(f"[CONSUMER] Esperando a Kafka... {e}")
            time.sleep(5)

def main():
    # 1. Esperar a que InfluxDB esté realmente listo
    print("[CONSUMER] Esperando estabilidad de servicios (15s)...")
    time.sleep(15) 
    
    consumer = connect_kafka()
    
    # 2. Conectar Influx dentro de un bloque try para capturar errores de Token
    try:
        client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
        write_api = client.write_api(write_options=SYNCHRONOUS)
        print(f"[CONSUMER] Conectado a InfluxDB. Procesando {TOPIC}...")
        
        for msg in consumer:
            event = msg.value
            if validate(event):
                event = transform(event)
                point = to_influx_point(event)
                write_api.write(INFLUX_BUCKET, INFLUX_ORG, point)
                # IMPORTANTE: Este print te dirá si el flujo está vivo
                print(f" √ Guardado: {event['source_name']} ({event['congestion_level']})")
    except Exception as e:
        print(f"[CONSUMER] ERROR CRÍTICO: {e}")

if __name__ == "__main__":
    main()