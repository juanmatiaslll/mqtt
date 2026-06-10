"""
mqtt_bridge.py
===============
Daemon de acoplamiento de protocolos (MQTT → HTTP).

Escucha los tópicos de telemetría del Broker MQTT, valida los payloads
con Pydantic, aplica un Deadband Filter (Filtro por Umbral de Cambio)
y envía los datos no redundantes a la API REST FastAPI para su
persistencia en SQLite.
"""

import json
import sys
import time
from datetime import datetime

import paho.mqtt.client as mqtt
import requests
from pydantic import BaseModel, Field, ValidationError

# ---------------------------------------------------------------------------
# Configuración del Bridge
# ---------------------------------------------------------------------------
MQTT_BROKER = "broker.emqx.io"
MQTT_PUERTO = 1883
MQTT_TOPIC = "unmsm/callao/camara/+/telemetria"

API_URL = "http://localhost:8000/lecturas/"

# Deadband Filter — parámetros configurables
UMBRAL_CAMBIO = 0.5        # °C — mínimo cambio para considerar el dato como nuevo
TIMEOUT_REPORTE = 60        # segundos — reporte forzoso aunque no haya cambio

# Cache en memoria: {camara_id: {"valor": float, "timestamp_envio": float}}
cache_ultimo_valor: dict[str, dict] = {}


# ---------------------------------------------------------------------------
# Esquema de validación (mismo que subscriber_reto.py)
# ---------------------------------------------------------------------------
class LecturaSensor(BaseModel):
    camara_id: str = Field(..., alias="sensor_id")
    timestamp: float
    valor: float = Field(..., ge=-50.0, le=100.0)
    unidad: str


# ---------------------------------------------------------------------------
# Lógica del Deadband Filter
# ---------------------------------------------------------------------------
def filtrar_por_umbral(camara_id: str, nuevo_valor: float) -> bool:
    """
    Retorna True si el dato DEBE enviarse a la API.

    Se envía si:
      - Es la primera vez que vemos esta cámara, o
      - La diferencia absoluta con el último valor supera UMBRAL_CAMBIO, o
      - Pasaron más de TIMEOUT_REPORTE segundos desde el último envío.
    """
    ahora = time.time()

    if camara_id not in cache_ultimo_valor:
        cache_ultimo_valor[camara_id] = {"valor": nuevo_valor, "timestamp_envio": ahora}
        return True

    entrada = cache_ultimo_valor[camara_id]
    diff = abs(nuevo_valor - entrada["valor"])
    tiempo_desde_ultimo = ahora - entrada["timestamp_envio"]

    if diff > UMBRAL_CAMBIO or tiempo_desde_ultimo > TIMEOUT_REPORTE:
        entrada["valor"] = nuevo_valor
        entrada["timestamp_envio"] = ahora
        return True

    return False


# ---------------------------------------------------------------------------
# Callbacks MQTT
# ---------------------------------------------------------------------------
def on_connect(client, userdata, flags, rc, properties):
    if rc == 0:
        print(f"Conectado al Broker MQTT ({MQTT_BROKER}:{MQTT_PUERTO})")
        client.subscribe(MQTT_TOPIC)
        print(f"Escuchando: {MQTT_TOPIC}")
    else:
        print(f"Error de conexión al Broker. Código: {rc}")
        sys.exit(1)


def on_message(client, userdata, msg):
    raw_payload = msg.payload.decode(errors="replace")
    print(f"\n[MQTT] Recibido en {msg.topic}")

    # --- 1. Decodificar JSON ------------------------------------------------
    try:
        data_json = json.loads(raw_payload)
    except json.JSONDecodeError as e:
        print(f"  JSON inválido — descartado: {e}")
        return

    # --- 2. Extraer camara_id del tópico ------------------------------------
    #   "unmsm/callao/camara/01/telemetria" -> split('/')[-2] = "01"
    topic_parts = msg.topic.split("/")
    if len(topic_parts) < 4:
        print(f"  Tópico con formato inesperado — descartado")
        return
    camara_id = topic_parts[-2]

    # --- 3. Validar con Pydantic --------------------------------------------
    try:
        lectura = LecturaSensor(**data_json)
    except ValidationError as e:
        print(f"  Violación de esquema — descartado: {e}")
        return

    print(f"  Válido — Cámara: {lectura.camara_id}, Valor: {lectura.valor} °C")

    # --- 4. Aplicar Deadband Filter ----------------------------------------
    if not filtrar_por_umbral(camara_id, lectura.valor):
        print(f"  Bloqueado por Deadband Filter (cambio < {UMBRAL_CAMBIO} °C "
              f"y < {TIMEOUT_REPORTE}s desde último envío)")
        return

    print(f"  Pasa filtro — enviando a API...")

    # --- 5. Enviar a FastAPI ------------------------------------------------
    api_payload = {
        "valor": lectura.valor,
        "camara_id": camara_id,
    }
    try:
        resp = requests.post(API_URL, json=api_payload, timeout=5)
        if resp.status_code == 201:
            print(f"  [DB Sincronizada] Lectura de {lectura.valor} °C guardada.")
        else:
            print(f"  API rechazó: {resp.status_code} — {resp.text}")
    except requests.ConnectionError:
        print(f"  API no disponible ({API_URL}) — dato perdido")
    except Exception as e:
        print(f"  Error inesperado enviando a API: {e}")


# ---------------------------------------------------------------------------
# Bucle principal
# ---------------------------------------------------------------------------
def main():
    print("Inicializando el Bridge de Acoplamiento SMAT...")
    print(f"  Broker: {MQTT_BROKER}:{MQTT_PUERTO}")
    print(f"  Tópico: {MQTT_TOPIC}")
    print(f"  API:    {API_URL}")
    print(f"  Umbral de cambio: {UMBRAL_CAMBIO} °C")
    print(f"  Timeout reporte:  {TIMEOUT_REPORTE} s")

    cliente = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    cliente.on_connect = on_connect
    cliente.on_message = on_message

    try:
        cliente.connect(MQTT_BROKER, MQTT_PUERTO, keepalive=60)
        cliente.loop_forever()
    except KeyboardInterrupt:
        print("\nBridge detenido por el administrador.")
    except Exception as e:
        print(f"Error fatal: {e}")
        sys.exit(1)
    finally:
        cliente.disconnect()


if __name__ == "__main__":
    main()
