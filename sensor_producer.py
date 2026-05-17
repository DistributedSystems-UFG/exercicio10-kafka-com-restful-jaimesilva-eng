import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
import const

producer = KafkaProducer(
    bootstrap_servers=[const.KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

sensor_id = "sensor-01"
last_temp = 25.0

while True:
    new_temp = last_temp + random.uniform(-2.0, 2.0)

    if abs(new_temp - last_temp) >= 0.5:
        event = {
            "sensor_id": sensor_id,
            "temperature": round(new_temp, 2),
            "timestamp": datetime.now().isoformat()
        }

        producer.send(const.RAW_TOPIC, event)
        producer.flush()

        print("Evento produzido:", event)

        last_temp = new_temp

    time.sleep(2)
