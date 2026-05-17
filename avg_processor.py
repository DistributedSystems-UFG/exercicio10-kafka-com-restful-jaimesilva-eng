import json
from datetime import datetime, timedelta
from kafka import KafkaConsumer, KafkaProducer
import const

readings = []

consumer = KafkaConsumer(
    const.RAW_TOPIC,
    bootstrap_servers=[const.KAFKA_BROKER],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="avg-processor-group"
)

producer = KafkaProducer(
    bootstrap_servers=[const.KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

for msg in consumer:
    event = msg.value
    readings.append(event)

    now = datetime.fromisoformat(event["timestamp"])
    limit = now - timedelta(hours=2)

    recent = [
        r for r in readings
        if r["sensor_id"] == event["sensor_id"]
        and datetime.fromisoformat(r["timestamp"]) >= limit
    ]

    avg = sum(r["temperature"] for r in recent) / len(recent)

    avg_event = {
        "sensor_id": event["sensor_id"],
        "average": round(avg, 2),
        "timestamp": datetime.now().isoformat(),
        "samples": len(recent)
    }

    producer.send(const.AVG_TOPIC, avg_event)
    producer.flush()

    print("Evento processado:", avg_event)
