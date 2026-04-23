# Pipeline de Tráfico en Tiempo Real — Mérida, Yucatán

Este proyecto implementa un pipeline de datos completo utilizando una arquitectura de microservicios para monitorear el tráfico en intersecciones clave de la ciudad de Mérida.

## Arquitectura
- **Producer**: Simula eventos de tráfico en tiempo real (Mérida).
- **Kafka & Zookeeper**: Orquestación y transporte de mensajes.
- **Consumer (ETL)**: Procesa los datos, calcula niveles de congestión y genera alertas.
- **InfluxDB**: Base de datos de series de tiempo para almacenamiento.
- **Dashboard**: Interfaz visual en Plotly Dash para monitoreo en el puerto 8050.

## Cómo ejecutar
1. Asegúrate de tener Docker y Docker Compose instalados.
2. Clona el repositorio y entra a la carpeta.
3. Ejecuta el comando:
   ```bash
   docker compose up --build