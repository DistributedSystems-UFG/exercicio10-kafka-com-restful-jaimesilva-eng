import json
import sqlite3
import threading

from flask import Flask, jsonify
from kafka import KafkaConsumer

import const


app = Flask(__name__)


def init_db():
    conn = sqlite3.connect(const.DB_FILE)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS temperature_average (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor_id TEXT NOT NULL,
            average REAL NOT NULL,
            timestamp TEXT NOT NULL
        )
    """)

    conn.commit()
    conn.close()


def save_average(sensor_id, average, timestamp):
    conn = sqlite3.connect(const.DB_FILE)
    cur = conn.cursor()

    cur.execute(
        """
        INSERT INTO temperature_average (sensor_id, average, timestamp)
        VALUES (?, ?, ?)
        """,
        (sensor_id, average, timestamp)
    )

    conn.commit()
    conn.close()


def kafka_consumer_worker():
    consumer = KafkaConsumer(
        const.AVG_TOPIC,
        bootstrap_servers=[const.KAFKA_BROKER],
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="storage-rest-service-group"
    )

    for msg in consumer:
        event = msg.value

        save_average(
            event["sensor_id"],
            event["average"],
            event["timestamp"]
        )

        print("Salvo no banco:", event)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "status": "OK",
        "service": "temperature-rest-service"
    })


@app.route("/latest/<sensor_id>", methods=["GET"])
def get_latest_average(sensor_id):
    conn = sqlite3.connect(const.DB_FILE)
    cur = conn.cursor()

    cur.execute("""
        SELECT sensor_id, average, timestamp
        FROM temperature_average
        WHERE sensor_id = ?
        ORDER BY id DESC
        LIMIT 1
    """, (sensor_id,))

    row = cur.fetchone()
    conn.close()

    if row is None:
        return jsonify({
            "sensor_id": sensor_id,
            "average": None,
            "timestamp": None,
            "message": "NOT FOUND"
        }), 404

    return jsonify({
        "sensor_id": row[0],
        "average": row[1],
        "timestamp": row[2]
    })


@app.route("/history/<sensor_id>", methods=["GET"])
def get_history(sensor_id):
    conn = sqlite3.connect(const.DB_FILE)
    cur = conn.cursor()

    cur.execute("""
        SELECT sensor_id, average, timestamp
        FROM temperature_average
        WHERE sensor_id = ?
        ORDER BY id ASC
    """, (sensor_id,))

    rows = cur.fetchall()
    conn.close()

    records = []

    for row in rows:
        records.append({
            "sensor_id": row[0],
            "average": row[1],
            "timestamp": row[2]
        })

    return jsonify({
        "sensor_id": sensor_id,
        "records": records,
        "total": len(records)
    })


@app.route("/sensors", methods=["GET"])
def list_sensors():
    conn = sqlite3.connect(const.DB_FILE)
    cur = conn.cursor()

    cur.execute("""
        SELECT DISTINCT sensor_id
        FROM temperature_average
        ORDER BY sensor_id ASC
    """)

    rows = cur.fetchall()
    conn.close()

    sensors = [row[0] for row in rows]

    return jsonify({
        "sensors": sensors,
        "total": len(sensors)
    })


def main():
    init_db()

    kafka_thread = threading.Thread(
        target=kafka_consumer_worker,
        daemon=True
    )
    kafka_thread.start()

    print("Serviço REST iniciado.")
    print(f"Kafka broker: {const.KAFKA_BROKER}")
    print(f"Tópico consumido: {const.AVG_TOPIC}")
    print(f"Banco SQLite: {const.DB_FILE}")

    app.run(
        host=const.REST_HOST,
        port=int(const.REST_PORT)
    )


if __name__ == "__main__":
    main()
