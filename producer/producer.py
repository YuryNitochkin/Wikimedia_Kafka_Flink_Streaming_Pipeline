import os
import json
import time
import requests
from confluent_kafka import Producer

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "wikimedia.recentchange"
STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"

# Обязательный User-Agent для Wikimedia (иначе забанят)
HEADERS = {
    "User-Agent": "DE-Portfolio-Project-3/1.0 (https://github.com/YuryNitochkin/Wikimedia_Kafka_Flink_Streaming_Pipeline)"
}

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    # Если все ок, не спамим в консоль на каждое сообщение (их слишком много)
    # else:
    #     print(f"✅ Delivered to {msg.topic()} [{msg.partition()}]")

def main():
    # Настраиваем продюсера
    kafka_producer = Producer({"bootstrap.servers": KAFKA_SERVERS})

    print(f"🚀 Начинаем слушать поток: {STREAM_URL}")

    while True:
        try:
            # Подключаемся к SSE потоку
            with requests.get(STREAM_URL, headers=HEADERS, stream=True, timeout=60) as response:
                response.raise_for_status()
                print("✅ Успешно подключились к Wikimedia SSE")

                for line in response.iter_lines():
                    if line:
                        decoded_line = line.decode('utf-8')
                        
                        # Парсим SSE формат (строки начинаются с "data: ")
                        if decoded_line.startswith("data: "):
                            json_str = decoded_line[6:]
                            try:
                                event = json.loads(json_str)
                                
                                # Отправляем в Kafka (encode обязателен для confluent-kafka)
                                kafka_producer.produce(
                                    topic=TOPIC,
                                    value=json.dumps(event).encode("utf-8"),
                                    callback=delivery_report,
                                )
                                # poll(0) нужен для обработки коллбеков доставки без блокировки
                                kafka_producer.poll(0)
                                
                            except json.JSONDecodeError:
                                pass # Пропускаем битые строки

        except requests.exceptions.RequestException as e:
            print(f"⚠️ Connection lost: {e}. Reconnecting in 5s...")
            time.sleep(5)
        except KeyboardInterrupt:
            print("🛑 Остановка продюсера...")
            kafka_producer.flush()
            break

if __name__ == "__main__":
    main()