FROM python:3.11-slim
WORKDIR /app
RUN pip install kafka-python influxdb-client
COPY . .
CMD ["python", "processor.py"]