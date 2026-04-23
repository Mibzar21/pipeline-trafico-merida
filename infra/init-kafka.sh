#!/bin/bash

# Esperar a que Kafka esté listo (reintenta cada 2 segundos)
echo "Esperando a que Kafka esté disponible en kafka:9092..."
until kafka-topics --bootstrap-server kafka:9092 --list > /dev/null 2>&1; do
  echo "Kafka no está listo todavía - esperando..."
  sleep 2
done

echo "Kafka está listo. Creando tópico 'traffic-events'..."
kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic traffic-events --replication-factor 1 --partitions 1

echo "Tópico creado exitosamente. Finalizando proceso de infra."