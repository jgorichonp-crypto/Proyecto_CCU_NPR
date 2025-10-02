import os
import json
import time
import snap7 # Importa la librería snap7 para interactuar con el PLC Siemens
import struct # Para empaquetar y desempaquetar datos binarios
from kafka import KafkaProducer # Para enviar mensajes a Kafka

# --- Configuración de variables de entorno ---
# Se obtienen las configuraciones del entorno, que son ideales para Docker.
KAFKA_BROKER = os.getenv("KAFKA_BROKER") # Dirección del broker de Kafka (ej. "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC")   # Tema de Kafka al que se enviarán los datos (ej. "plc_data_1")
PLC_IP = os.getenv("PLC_IP")             # Dirección IP del PLC Siemens
PLC_RACK = int(os.getenv("PLC_RACK", 0)) # Rack del PLC (por defecto 0)
PLC_SLOT = int(os.getenv("PLC_SLOT", 1)) # Slot del PLC (por defecto 1)

# Ruta al archivo de configuración de lectura del PLC dentro del contenedor Docker
# Permite definir dinámicamente qué datos leer del PLC.
CONFIG_FILE_PATH = os.getenv("PLC_CONFIG_FILE", "/app/plc_read_config.json")

# --- Cargar la configuración de lectura del PLC desde un archivo ---
# Se intenta abrir y cargar el archivo JSON que describe los bloques de datos a leer.
PLC_READ_CONFIG = []
try:
    with open(CONFIG_FILE_PATH, 'r') as f:
        PLC_READ_CONFIG = json.load(f)
    # Se valida que la configuración sea una lista, como se espera.
    if not isinstance(PLC_READ_CONFIG, list):
        raise ValueError("El archivo de configuración debe contener una lista JSON de objetos.")
    print(f"Configuración de lectura del PLC cargada desde {CONFIG_FILE_PATH}: {PLC_READ_CONFIG}")
except FileNotFoundError:
    print(f"Error FATAL: El archivo de configuración del PLC no se encontró en {CONFIG_FILE_PATH}. El script se detendrá.")
    exit(1) # El script no puede continuar sin el archivo de configuración.
except (json.JSONDecodeError, ValueError) as e:
    print(f"Error FATAL al parsear el archivo de configuración del PLC: {e}. Asegúrate de que es un JSON válido. El script se detendrá.")
    exit(1) # JSON inválido impide la lectura correcta.
except Exception as e:
    print(f"Error FATAL inesperado al cargar la configuración del PLC: {e}. El script se detendrá.")
    exit(1) # Cualquier otro error al cargar es crítico.

# --- Configuración de la conexión a Kafka ---
# Se intenta inicializar el productor de Kafka. Si falla, el script termina.
producer = None
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        request_timeout_ms=30000, # Tiempo máximo para que una solicitud de Kafka se complete (30 segundos).
        api_version=(0, 10, 1)    # Especifica la versión de la API de Kafka para compatibilidad.
    )
    print("Conexión a Kafka exitosa.")
except Exception as e:
    print(f"Error FATAL al conectar a Kafka: {e}. El script se detendrá.")
    exit(1) # La conexión a Kafka es esencial para el funcionamiento del script.

def read_plc_data(plc_client, read_config):
    """
    Lee datos del PLC en bloques basándose en una configuración proporcionada.
    Esta función itera sobre la configuración de bloques, realiza una única lectura
    por cada bloque del PLC y luego extrae las variables individuales de esos bloques.

    Args:
        plc_client (snap7.client.Client): Instancia del cliente Snap7 conectado al PLC.
        read_config (list): Lista de diccionarios que describen los bloques de datos
                            y las variables dentro de ellos a leer.

    Returns:
        dict or None: Un diccionario con los nombres de las variables y sus valores leídos,
                      o None si ocurrieron errores críticos y no se pudo obtener ningún dato.
    """
    data = {}    # Diccionario para almacenar los datos finales leídos.
    errors = []  # Lista para acumular cualquier error o advertencia durante la lectura.

    for block_config in read_config:
        try:
            db_num = block_config.get("db")               # Número del Data Block.
            start_byte = block_config.get("start_byte")   # Byte de inicio de la lectura del bloque.
            read_length = block_config.get("read_length") # Longitud total del bloque a leer en bytes.
            variables = block_config.get("variables", []) # Lista de variables dentro de este bloque.

            # Validación básica de la configuración del bloque.
            if db_num is None or start_byte is None or read_length is None:
                errors.append(f"Configuración de bloque incompleta: {block_config}. Se omite el bloque.")
                continue

            # Asegura que la longitud del bloque a leer sea positiva.
            if read_length <= 0:
                errors.append(f"read_length debe ser positivo para DB{db_num}, start_byte {start_byte}. Se omite el bloque.")
                continue

            # --- Realizar una ÚNICA lectura del bloque de bytes completo del PLC ---
            block_bytes = plc_client.db_read(db_num, start_byte, read_length)

            # --- Procesar las variables individuales dentro del bloque de bytes leído ---
            for var_item in variables:
                offset = var_item.get("offset")   # Offset de la variable dentro del bloque leído.
                length = var_item.get("length")   # Longitud en bytes de la variable.
                name = var_item.get("name")       # Nombre con el que se identificará la variable.
                data_type = var_item.get("data_type", "float") # Tipo de dato esperado (por defecto 'float').

                # Verificar que el offset y la longitud estén dentro de los límites del bloque leído.
                if offset is None or length is None or (offset + length) > len(block_bytes):
                    errors.append(f"ADVERTENCIA: Offset o longitud fuera de límites para '{name}' en DB{db_num}. Se omite la variable.")
                    continue

                # Extraer los bytes específicos para esta variable del bloque de datos.
                var_bytes = block_bytes[offset : offset + length]

                # Validar que la longitud de los bytes extraídos coincide con la esperada.
                if len(var_bytes) != length:
                    errors.append(f"ADVERTENCIA: Longitud de bytes inesperada para '{name}'. Esperado {length}, obtenido {len(var_bytes)}. Se omite la variable.")
                    continue

                # --- Desempaquetar los bytes según el tipo de dato especificado ---
                try:
                    value = None
                    if data_type == "float":
                        # '>f' significa "big-endian float de 4 bytes".
                        value = struct.unpack(">f", var_bytes)[0]
                    elif data_type == "int":
                        # '>i' significa "big-endian int de 4 bytes". Ajustar a '>h' para WORD (2 bytes) si es necesario.
                        value = struct.unpack(">i", var_bytes)[0]
                    elif data_type == "bool":
                        # Para un booleano, se espera 1 byte.
                        if length != 1:
                            errors.append(f"ADVERTENCIA: Longitud incorrecta para tipo 'bool' en '{name}'. Debe ser 1 byte. Se omite la variable.")
                            continue
                        value = bool(var_bytes[0]) # 0 es False, cualquier otro valor es True.
                    else:
                        errors.append(f"ADVERTENCIA: Tipo de dato '{data_type}' no soportado para '{name}'. Se omite la variable.")
                        continue
                        
                    data[name] = value # Almacena el valor leído en el diccionario de datos.

                except struct.error as e:
                    errors.append(f"ADVERTENCIA: Error de desempacado para '{name}' (DB{db_num}, Offset {offset}, Len {length}): {e}. Asegúrate de que 'length' y 'data_type' son correctos. Se omite la variable.")
                except Exception as e:
                    errors.append(f"ADVERTENCIA: Error inesperado al procesar '{name}' (DB{db_num}, Offset {offset}): {e}. Se omite la variable.")

        except snap7.snap7exceptions.Snap7Exception as e:
            errors.append(f"ERROR: Error crítico de Snap7 al leer el bloque DB{db_num} (start_byte {start_byte}, length {read_length}): {e}. Todo el bloque se omite.")
        except Exception as e:
            errors.append(f"ERROR: Error inesperado al procesar el bloque del DB{db_num}: {e}. Todo el bloque se omite.")
    
    if errors:
        for err in errors:
            print(err) # Imprimir todos los errores y advertencias acumulados.
    
    # Devuelve los datos leídos si el diccionario no está vacío, de lo contrario, devuelve None.
    return data if data else None

# --- Lógica principal de ejecución continua ---
plc_client = snap7.client.Client() # Crea una instancia del cliente Snap7.
RETRY_INTERVAL_SECONDS = 5 # Intervalo para reintentar la conexión al PLC si falla.
READ_INTERVAL_SECONDS = 60  # Intervalo entre lecturas exitosas del PLC.

while True: # Bucle infinito para que el script esté siempre escuchando.
    try:
        # Intentar conectar al PLC si no está conectado.
        if not plc_client.get_connected():
            print(f"Intentando conectar a PLC Siemens en {PLC_IP}:{PLC_RACK}/{PLC_SLOT}...")
            try:
                plc_client.connect(PLC_IP, PLC_RACK, PLC_SLOT)
                if plc_client.get_connected():
                    print("Conexión a PLC exitosa. Iniciando lectura continua.")
                else:
                    print(f"Fallo al conectar al PLC. Reintentando en {RETRY_INTERVAL_SECONDS} segundos...")
                    time.sleep(RETRY_INTERVAL_SECONDS)
                    continue # Reinicia el bucle para intentar conectar de nuevo.
            except snap7.snap7exceptions.Snap7Exception as e:
                print(f"ERROR: Error de Snap7 al intentar conectar: {e}. Reintentando en {RETRY_INTERVAL_SECONDS} segundos...")
                time.sleep(RETRY_INTERVAL_SECONDS)
                continue # Reinicia el bucle para intentar conectar de nuevo.
            except Exception as e:
                print(f"ERROR: Error inesperado al intentar conectar: {e}. Reintentando en {RETRY_INTERVAL_SECONDS} segundos...")
                time.sleep(RETRY_INTERVAL_SECONDS)
                continue # Reinicia el bucle para intentar conectar de nuevo.

        # Si está conectado, leer los datos del PLC.
        real_plc_data = read_plc_data(plc_client, PLC_READ_CONFIG)

        # Si se obtuvieron datos válidos del PLC y el diccionario no está vacío.
        if real_plc_data is not None and real_plc_data:
            message_to_send = {
                "timestamp": int(time.time() * 1000), # Marca de tiempo actual en milisegundos.
                "source": PLC_IP,                     # Dirección IP del PLC como fuente.
                "data": real_plc_data,                # Los datos leídos del PLC.
            }
            # Intenta enviar el mensaje a Kafka.
            try:
                # .get(timeout=10) asegura que el script espere hasta 10 segundos para la confirmación de envío.
                producer.send(KAFKA_TOPIC, value=message_to_send).get(timeout=10)
                print(f"Mensaje enviado a Kafka: {message_to_send}")
            except Exception as e:
                print(f"ERROR: Fallo al enviar mensaje a Kafka: {e}. El mensaje no pudo ser entregado.")
        else:
            print("No se pudieron leer datos válidos del PLC en este ciclo. No se envió mensaje a Kafka.")

    except snap7.snap7exceptions.Snap7Exception as e:
        # Captura errores específicos de Snap7 (ej. desconexión durante la lectura).
        print(f"ERROR CRÍTICO: Error de comunicación con el PLC: {e}. Desconectando y reintentando conexión en {RETRY_INTERVAL_SECONDS} segundos...")
        if plc_client.get_connected():
            try:
                plc_client.disconnect() # Asegurarse de desconectar para limpiar el estado.
            except Exception as disconnect_e:
                print(f"ADVERTENCIA: Error al intentar desconectar el PLC después de un error de Snap7: {disconnect_e}")
        time.sleep(RETRY_INTERVAL_SECONDS)
    except Exception as e:
        # Captura cualquier otro error inesperado durante la ejecución principal.
        print(f"ERROR CRÍTICO: Se produjo un error inesperado en el bucle principal: {e}. Reintentando ciclo en {RETRY_INTERVAL_SECONDS} segundos...")
        if plc_client.get_connected(): # Intentar desconectar si el error no fue de conexión.
            try:
                plc_client.disconnect()
            except Exception as disconnect_e:
                print(f"ADVERTENCIA: Error al intentar desconectar el PLC después de un error inesperado: {disconnect_e}")
        time.sleep(RETRY_INTERVAL_SECONDS)

    # Espera antes del siguiente ciclo de lectura si todo fue bien.
    time.sleep(READ_INTERVAL_SECONDS)

# El script nunca debería llegar aquí si el bucle es True, a menos que se fuerce la salida.
print("El script ha terminado.")
