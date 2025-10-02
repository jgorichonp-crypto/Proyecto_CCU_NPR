import os
import json
import time
from opcua import Client, ua
from kafka import KafkaProducer

# --- Configuración de variables de entorno ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC")
# Ruta al archivo de configuración de lectura con múltiples IPs
CONFIG_FILE_PATH = os.getenv("OPCUA_SERVERS_CONFIG", "/app/opcua_servers_config.json")

# Intervalo de lectura en segundos
READ_INTERVAL_SECONDS = 60
# Intervalo de reintento de conexión en segundos
RETRY_INTERVAL_SECONDS = 5

# --- Cargar la configuración de lectura desde un archivo ---
OPCUA_SERVERS_CONFIG = []
try:
    with open(CONFIG_FILE_PATH, 'r') as f:
        OPCUA_SERVERS_CONFIG = json.load(f)
    if not isinstance(OPCUA_SERVERS_CONFIG, list):
        raise ValueError("El archivo de configuración debe contener una lista JSON de objetos.")
    print(f"Configuración de múltiples servidores OPC UA cargada desde {CONFIG_FILE_PATH}: {OPCUA_SERVERS_CONFIG}")
except FileNotFoundError:
    print(f"Error FATAL: El archivo de configuración no se encontró en {CONFIG_FILE_PATH}. El script se detendrá.")
    exit(1)
except (json.JSONDecodeError, ValueError) as e:
    print(f"Error FATAL al parsear el archivo de configuración: {e}. Asegúrate de que es un JSON válido. El script se detendrá.")
    exit(1)
except Exception as e:
    print(f"Error FATAL inesperado al cargar la configuración: {e}. El script se detendrá.")
    exit(1)

# --- Configuración de la conexión a Kafka ---
producer = None
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        request_timeout_ms=30000,
        api_version=(0, 10, 1)
    )
    print("Conexión a Kafka exitosa.")
except Exception as e:
    print(f"Error FATAL al conectar a Kafka: {e}. El script se detendrá.")
    exit(1)

def to_float_maybe(x):
    """
    Intenta convertir cualquier valor OPC UA a float.
    Retorna (valor_float, ok_bool).
    """
    try:
        # Caso 1: ya es un número (int, float, numpy, etc.)
        if isinstance(x, (int, float)):
            return (float(x), True)
        
        # Caso 2: es un objeto opcua.ua.* (ej: ua.UInt32, ua.Double, etc.)
        if hasattr(x, "value"):
            inner = x.value
            if isinstance(inner, (int, float)):
                return (float(inner), True)
        
        # Caso 3: convertir a string y luego a float (último recurso)
        s = str(x).strip().replace(",", ".")
        if s.lower() in ("true", "false"):
            return (1.0 if s.lower() == "true" else 0.0, True)
        return (float(s), True)

    except (ValueError, TypeError, AttributeError, OverflowError):
        return (0.0, False)
    except Exception as e:
        print(f"ADVERTENCIA: Fallo al convertir el valor: {x!r}. Error: {e}")
        return (0.0, False)

def read_opcua_data(client: Client, read_config):
    """
    Lee datos de múltiples nodos OPC UA basados en una configuración.
    """
    data = {}
    errors = []
    for item in read_config:
        name = item.get("name")
        nodeid_str = item.get("nodeid")
        if name is None or nodeid_str is None:
            errors.append(f"ADVERTENCIA: Configuración de nodo incompleta: {item}. Se omite.")
            continue
        try:
            node = client.get_node(nodeid_str)
            raw = node.get_value()
            print(raw)
            val, ok = to_float_maybe(raw)
            if not ok:
                errors.append(f"ADVERTENCIA: No se pudo convertir el valor para el nodo '{name}' ({nodeid_str}). Valor crudo: {raw!r}")
                val = 0.0
            data[name] = val
        except Exception as e:
            errors.append(f"ERROR: No se pudo leer el nodo '{name}' ({nodeid_str}): {e}")

    if errors:
        for err in errors:
            print(err)
    return data if data else None

# Diccionario para mantener las conexiones abiertas
opcua_clients = {}

while True:
    for server_config in OPCUA_SERVERS_CONFIG:
        ip = server_config.get("ip")
        nodes_config = server_config.get("nodes")
        
        if not ip or not nodes_config:
            print(f"ADVERTENCIA: Configuración de servidor incompleta, se omite: {server_config}")
            continue

        try:
            # FIX: Eliminar la validación `is_connected` que causa el error.
            # En su lugar, el bloque `try...except` alrededor de client.connect() manejará la reconexión.
            if ip not in opcua_clients:
                print(f"Intentando conectar a OPC UA en {ip}:4840...")
                client = Client(f"opc.tcp://{ip}:4840")
                client.connect()
                opcua_clients[ip] = client
                print(f"Conexión a OPC UA en {ip} exitosa. Iniciando lectura continua.")

            opcua_data = read_opcua_data(opcua_clients[ip], nodes_config)

            if opcua_data is not None and opcua_data:
                message_to_send = {
                    "timestamp": int(time.time() * 1000),
                    "source": ip,
                    "data": opcua_data,
                }
                print(message_to_send)
                try:
                    producer.send(KAFKA_TOPIC, value=message_to_send).get(timeout=10)
                    print(f"Mensaje enviado a Kafka desde {ip}: {message_to_send}")
                except Exception as e:
                    print(f"ERROR: Fallo al enviar mensaje a Kafka: {e}. El mensaje desde {ip} no pudo ser entregado.")
            else:
                print(f"No se pudieron leer datos válidos de OPC UA desde {ip} en este ciclo. No se envió mensaje a Kafka.")

        except Exception as e:
            # Este bloque se ejecutará si la conexión falla o se pierde
            print(f"ERROR CRÍTICO: Se produjo un error inesperado con el servidor {ip}: {e}. Desconectando y reintentando en el próximo ciclo.")
            if ip in opcua_clients:
                try:
                    opcua_clients[ip].disconnect()
                    del opcua_clients[ip]
                except Exception as disconnect_e:
                    print(f"ADVERTENCIA: Error al intentar desconectar OPC UA desde {ip}: {disconnect_e}")
    
    # Espera antes del siguiente ciclo de lectura para todos los servidores
    time.sleep(READ_INTERVAL_SECONDS)

print("El script ha terminado.")