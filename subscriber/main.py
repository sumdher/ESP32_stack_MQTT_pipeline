import json
import logging
import os
import time

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

MQTT_HOST = os.environ["MQTT_HOST"]
MQTT_PORT = int(os.environ.get("MQTT_PORT", 1883))
MQTT_USER = os.environ["MQTT_USER"]
MQTT_PASS = os.environ["MQTT_PASS"]

INFLUX_URL = os.environ["INFLUX_URL"]
INFLUX_TOKEN = os.environ["INFLUX_TOKEN"]
INFLUX_ORG = os.environ["INFLUX_ORG"]
INFLUX_BUCKET = os.environ["INFLUX_BUCKET"]

influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx.write_api(write_options=SYNCHRONOUS)


def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        log.info("MQTT connected to %s:%d", MQTT_HOST, MQTT_PORT)
        client.subscribe([("esp32/data", 1), ("esp32/status", 1)])
    else:
        log.error("MQTT connect failed rc=%d", rc)


def on_message(client, userdata, msg):
    try:
        if msg.topic == "esp32/status":
            status = msg.payload.decode()
            log.info("device status: %s", status)
            point = (
                Point("status")
                .tag("device", "esp32s3-01")
                .field("online", 1 if status == "online" else 0)
            )
            write_api.write(bucket=INFLUX_BUCKET, record=point)
            return

        data = json.loads(msg.payload)
        device = data.get("device", "esp32s3-01")

        point = Point("telemetry").tag("device", device)

        # Use ESP32 timestamp only after NTP is configured and value is plausible
        ts = data.get("timestamp")
        if ts and ts > 1_000_000_000:
            point.time(ts, WritePrecision.SECONDS)

        if "uptime" in data:
            point.field("uptime_ms", int(data["uptime"]))
        if "rssi" in data:
            point.field("rssi", int(data["rssi"]))

        sensors = data.get("sensors", {})
        for key in ("temperature", "humidity", "pressure", "gas"):
            if key in sensors:
                point.field(key, float(sensors[key]))

        accel = sensors.get("accel", {})
        for axis in ("x", "y", "z"):
            if axis in accel:
                point.field(f"accel_{axis}", float(accel[axis]))

        write_api.write(bucket=INFLUX_BUCKET, record=point)
        log.debug("wrote telemetry device=%s rssi=%s", device, data.get("rssi"))

    except Exception as exc:
        log.error("failed to process %s: %s", msg.topic, exc)


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=2, max_delay=30)

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            client.loop_forever()
        except Exception as exc:
            log.error("connection error: %s — retrying in 10s", exc)
            time.sleep(10)


if __name__ == "__main__":
    main()
