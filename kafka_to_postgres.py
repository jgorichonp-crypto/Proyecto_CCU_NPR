import os
import json
import time
import psycopg2
from kafka import KafkaConsumer
import re
from datetime import datetime, timezone

# --- Configuración de variables de entorno ---
# Broker de Kafka (ej. "kafka:29092")
KAFKA_BROKER = os.getenv("KAFKA_BROKER")
# Tema de Kafka a escuchar (ej. "plc_data_1")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC")
# Host de PostgreSQL (ej. "postgres" si está en el mismo docker-compose)
POSTGRES_HOST = os.getenv("POSTGRES_HOST")
# Nombre de la base de datos de PostgreSQL (ej. "plc_data_db")
POSTGRES_DB = os.getenv("POSTGRES_DB")
# Usuario de PostgreSQL (ej. "user")
POSTGRES_USER = os.getenv("POSTGRES_USER")
# Contraseña de PostgreSQL (ej. "password")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# --- Configuración de la base de datos ---
# Nombre de la tabla donde se insertarán los datos
DB_TABLE = os.getenv("DB_TABLE") 

# --- Configuración de la conexión a Kafka ---
consumer = None
try:
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset='earliest',       # Comienza a leer desde el inicio del tópico si no hay offset guardado.
        enable_auto_commit=True,            # Confirma automáticamente los offsets de los mensajes procesados.
        group_id='my-postgres-consumer-group', # ID del grupo de consumidores.
        value_deserializer=lambda x: json.loads(x.decode('utf-8')), # Deserializa los mensajes JSON de Kafka.
        request_timeout_ms=60000,           # Tiempo de espera para solicitudes a Kafka.
        api_version=(0, 10, 1)              # Versión de la API de Kafka.
    )
    # Suscribe al tópico especificado. Usamos re.compile para mayor flexibilidad,
    # aunque para un solo tópico fijo, `consumer.subscribe([KAFKA_TOPIC])` también funciona.
    consumer.subscribe(pattern=re.compile(f"^{KAFKA_TOPIC}$")) # Aseguramos que sea el tópico exacto.
    print(f"Conexión a Kafka exitosa. Escuchando tópico: {KAFKA_TOPIC}")

except Exception as e:
    print(f"Error FATAL al conectar a Kafka: {e}. El script se detendrá.")
    exit(1) # Salir si no se puede conectar a Kafka

# --- Conexión a PostgreSQL y Bucle de Procesamiento ---
conn = None
cursor = None
try:
    # Intenta conectar a PostgreSQL
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )
    cursor = conn.cursor()
    print("Conexión a PostgreSQL exitosa.")

    # Bucle infinito para escuchar y procesar mensajes de Kafka
    print(f"Esperando mensajes en el tópico '{KAFKA_TOPIC}'...")
    for message in consumer:
        try:
            data = message.value
            timestamp = data.get("timestamp")
            source = data.get("source")
            plc_metrics = data.get("data", {}) # Diccionario con las variables del PLC

            # Validar que los datos esenciales estén presentes
            if timestamp is None or source is None:
                print(f"ADVERTENCIA: Mensaje incompleto recibido, falta timestamp o source. Mensaje: {data}. Se omite.")
                continue
            if not isinstance(plc_metrics, dict):
                print(f"ADVERTENCIA: 'data' no es un diccionario válido. Mensaje: {data}. Se omite.")
                continue

            # Iterar sobre las variables/valores del diccionario 'data' del mensaje de Kafka
            # e insertarlos como filas separadas en PostgreSQL.
            for variable, valor in plc_metrics.items():
                dt = datetime.fromtimestamp(timestamp / 1000.0, tz=timezone.utc)
                sql = f"""
                INSERT INTO {DB_TABLE} (timestamp, source, variable, valor)
                VALUES (%s, %s, %s, %s)
                """
                # Convertir el valor a string para que se ajuste a VARCHAR(255)
                # Esto es importante ya que 'valor' puede ser float, int, bool.
                cursor.execute(sql, (dt, source, variable, str(valor))) 
                print(f"Insertado en DB: (Timestamp: {timestamp}, Source: {source}, Variable: {variable}, Valor: {valor})")
            
            conn.commit() # Confirma todas las inserciones para este mensaje de Kafka.

        except Exception as e:
            print(f"ERROR: Fallo al procesar el mensaje o insertar en la DB: {e}. Mensaje original: {message.value}")
            conn.rollback() # Revierte las inserciones de este mensaje en caso de error.

except psycopg2.Error as e: # Captura errores específicos de PostgreSQL.
    print(f"Error FATAL al conectar o interactuar con PostgreSQL: {e}. El script se detendrá.")
    exit(1)
except Exception as e: # Captura otros errores inesperados en el bucle principal.
    print(f"Error FATAL inesperado en el consumidor de Kafka/PostgreSQL: {e}. El script se detendrá.")
    exit(1)
finally:
    # Bloque finally para asegurar que las conexiones se cierren correctamente.
    if consumer:
        consumer.close()
        print("Consumidor de Kafka cerrado.")
    if conn:
        cursor.close()
        conn.close()
        print("Conexión a PostgreSQL cerrada.")
    print("Script finalizado.")

