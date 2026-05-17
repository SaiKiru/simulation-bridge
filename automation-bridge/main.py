from fastapi import FastAPI, Request
from fastapi_mqtt import FastMQTT, MQTTConfig
from datetime import datetime
import asyncio
import uvicorn
import re
import os

app = FastAPI()

MQTT_HOST = os.environ.get("MQTT_BROKER", "localhost")

mqtt_config = MQTTConfig(
    host=MQTT_HOST,
    port=1883
)

mqtt = FastMQTT(config=mqtt_config)
mqtt.init_app(app)


@app.get("/")
async def sample():
    return "Hello world!"

@app.post("/alerts")
async def default_webhook(request: Request):
    """
    Example webhook. Guide for creating new webhooks and automation scripts 
    """

    received_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    data = await request.json()

    for alert in data.get('alerts', []):
        status = alert.get('status', '')

        if status != "firing":
            continue

        labels = alert.get('labels', {})

        node_id = int(labels.get('node_id', '0'))
        prop = labels.get('alertname', 'Unknown Property')
        value = alert.get('values', []).get('A')
        value_string = alert.get('valueString', '')

        print(f"[{received_at}] Device: {node_id} | Property: {prop} | Value: {value} || {value_string}")

        if prop == "CupCarbon High Latency Alert":
            handle_latency(node_id, value)

    return {"status": "sent"}


def handle_latency(node_id: int, value: int):
    if value > 5:
        mqtt.publish("cupcarbon/instructions", f"[POWER_DOWN] {node_id} 0.2")
    elif value > 3:
        mqtt.publish("cupcarbon/instructions", f"[POWER_DOWN] {node_id} 0.1")
    elif value > .9:
        mqtt.publish("cupcarbon/instructions", f"[POWER_DOWN] {node_id} 0.05")
    else:
        mqtt.publish("cupcarbon/instructions", f"[POWER_UP] {node_id} 0.01")

    # instructions
    # [POWER_DOWN] <node_id> <value>
    # [POWER_UP] <node_id> <value>
    
    


def get_query_value(raw_value: str):
    """
    Gets the value from the raw_value property returned by Grafana. Use if the value cannot be found in A, and is complex.
    Example usage:
    value_string = alert.get('valueString', '')
    raw_value = get_query_value(value_string)
    handle_latency(id, raw_value)
    """

    blocks = re.findall(r"\[[^]]+]", raw_value)

    processed_val = 0

    for block in blocks:
        if "type='query'" in block:
            value_match = re.search(r"value=([\d.]+)", block)

            if value_match:
                raw_value = value_match.group(1)
                clean_val = raw_value.strip("'\"")

                try:
                    processed_val = float(clean_val)
                except ValueError:
                    processed_val = clean_val

                return processed_val


if __name__ == "__main__":
    print("\nView the documentation at http://localhost:8080/docs\n")
    uvicorn.run(app, host="0.0.0.0", port=8080)
