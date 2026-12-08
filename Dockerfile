# Multi-purpose Python runtime image cho Bridge, Consumer, Sensor va Web Lab
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY anomaly_detector.py bridge.py consumer.py sensor.py web_lab.py benchmark_experiments.py ./
COPY web_ui ./web_ui

# Chay bang tai khoan non-root theo nguyen tac Least Privilege
RUN useradd --create-home --shell /bin/bash iotuser && chown -R iotuser:iotuser /app
USER iotuser

EXPOSE 8090

CMD ["python", "bridge.py"]
