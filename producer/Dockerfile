FROM python:3.11-slim

WORKDIR /app

# confluent-kafka требует компилятор для установки (librdkafka)
# Но для slim-образа лучше ставить готовые wheels, они есть в pip
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

CMD ["python", "-u", "producer.py"]