FROM python:3.11-slim
WORKDIR /app
RUN pip install pandas plotly dash influxdb-client numpy==1.26.4
COPY . .
CMD ["python", "app.py"]