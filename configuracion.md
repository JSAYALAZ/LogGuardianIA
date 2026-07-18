# Guía de Implementación: Pipeline de Detección de Logs Anómalos en Tiempo Real con IA en el Borde y Notificación en la Nube (AWS)

Esta guía técnica proporciona los pasos y especificaciones de arquitectura necesarios para implementar un pipeline robusto, escalable y tolerante a fallos para la detección e informe de logs anómalos. El sistema procesa los datos en el borde (Edge Computing) y propaga las alertas de manera eficiente y segura hacia la nube.

---

## 📋 1. Arquitectura General y Flujo de Datos

### 1.1. Flujo de Datos General

1. **VM Linux Local:** Monitorea y recolecta los logs del sistema, transmitiéndolos en tiempo real a la Raspberry Pi a través de la red local mediante un protocolo de red TCP.
2. **Raspberry Pi (Inferencia en el Borde):** Recibe el flujo de datos por medio de un listener asíncrono en memoria, preprocesa los datos, ejecuta el modelo de IA empaquetado y, en caso de anomalía, genera una alerta estructurada.
3. **Caché Local e Hilo de Control:** Si la conexión a Internet está disponible, la alerta se despacha de inmediato; de lo contrario, se almacena en una caché local híbrida optimizada para preservar la vida útil de la tarjeta MicroSD.
4. **AWS SNS (Topic de Alertas):** Recibe la alerta desde la Raspberry Pi y realiza una distribución *Fan-out*.
5. **Canales de Suscripción (Fan-out):**
   - **Correo Electrónico:** Envío directo e inmediato de notificaciones críticas al administrador de seguridad.
   - **AWS SQS:** Cola de mensajería estándar para la ingesta asíncrona de alertas.
6. **Backend de Aplicación Web:** Consume los mensajes de AWS SQS mediante *Long Polling* y actualiza el Dashboard web de monitoreo en tiempo real (vía WebSockets o SSE).

### 1.2. Diagrama de la Arquitectura

```mermaid
graph TD
    subgraph LAN_Local [Red Local LAN]
        VM[Máquina Virtual Linux<br>Emisor de Logs] -->|TCP:5044<br>Filebeat / Syslog| RPi_Buf[Listener TCP<br>Buffer en RAM]
        
        subgraph RPi [Raspberry Pi - Inferencia en el Borde]
            RPi_Buf -->|Encolado asíncrono| RPi_Inference[Motor de Inferencia AI<br>Modelo .pks / systemd Daemon]
            RPi_Inference -->|Anomalía detectada| RPi_Cache[Caché Híbrida local<br>RAM + SQLite WAL]
            RPi_Cache -->|Store & Forward| RPi_Worker[Background Worker<br>Retry & AWS Publisher]
        end
    end

    subgraph AWS_Cloud [Nube AWS]
        RPi_Worker -->|Publicación HTTPS<br>sns:Publish| AWS_SNS[AWS SNS Topic<br>Alertas de Seguridad]
        
        AWS_SNS -->|Suscripción Email| Admin_Email[Administrador<br>Correo Electrónico]
        AWS_SNS -->|Fan-Out SQS Subscription| AWS_SQS[AWS SQS Queue<br>Cola de Alertas]
    end

    subgraph Backend_App [Infraestructura Monitoreo]
        AWS_SQS -->|Long Polling<br>WaitTimeSeconds=20| Web_Backend[Servidor Web Backend]
        Web_Backend -->|WebSockets / SSE| Dashboard[Dashboard en Tiempo Real]
    end

    style LAN_Local fill:#f5f5f7,stroke:#333,stroke-width:1px
    style RPi fill:#e6f3ff,stroke:#0066cc,stroke-width:1px
    style AWS_Cloud fill:#ffe6cc,stroke:#ff9900,stroke-width:1px
    style Backend_App fill:#e6ffe6,stroke:#00cc66,stroke-width:1px
```

---

## 🔄 2. Tolerancia a Fallos y Lógica de Control (Store-and-Forward)

### 2.1. Lógica de Reintentos y Background Worker

Para lograr tolerancia a fallas de comunicación con AWS, la transmisión de alertas se delega a un hilo de procesamiento secundario (*Background Worker*) que implementa el patrón **Store-and-Forward** (Almacenar y reenviar):

```text
       [Módulo de Inferencia IA]
                  │
                  ▼
         [Alerta de Anomalía]
                  │
                  ▼
     [Verificar Estado de Red]
                  │
        ┌─────────┴─────────┐
    ¿Conectado?         ¿Desconectado?
        │                   │
        ▼                   ▼
[Enviar a AWS SNS]   [Guardar en SQLite WAL]
(De inmediato)       (Agrupado por Transacciones)
                            │
                            ▼
                     [Monitorear Red]
                     (Exponential Backoff Ping)
                            │
                            ▼
                    ¿Red Restablecida?
                            │
                            ▼
                     [Leer SQLite]
                     (Lote secuencial FIFO)
                            │
                            ▼
                     [Publicar en AWS SNS]
                     (Confirmado -> Eliminar de SQLite)
```

### 2.2. Detalles del Algoritmo del Dispatcher Worker

1. **Estado Conectado:**
   - Consume alertas desde la cola en memoria RAM.
   - Intenta publicar a AWS SNS. Si el envío es exitoso, la alerta se descarta de la memoria.
2. **Transición a Estado Desconectado:**
   - Si una llamada de API a AWS SNS falla por *timeout* o error de red (ej. DNS no resuelto, Socket error):
     - El Worker bloquea el despacho directo.
     - Marca el estado global del sistema como `OFFLINE`.
     - Toma todas las alertas acumuladas en la RAM y las escribe de manera masiva en una única transacción SQL (`BEGIN TRANSACTION; ... COMMIT;`) en la base de datos local SQLite, liberando la memoria.
3. **Monitoreo de Conectividad (Modo Offline):**
   - El Worker ejecuta una tarea de sondeo de red periódica mediante peticiones HTTP(S) ligeras hacia el endpoint de AWS SNS.
   - **Algoritmo de Retraso de Reintentos (Exponential Backoff con Jitter):**
     - El intervalo entre sondeos se calcula dinámicamente para evitar inundar la pila de red:
       `T_wait = min(T_max, T_base * 2^attempt) + random_jitter`
     - Valores sugeridos: `T_base = 5s`, `T_max = 300s`.
4. **Restablecimiento y Vaciado (Forwarding):**
   - Al detectar respuesta exitosa de red, el sistema cambia a estado `ONLINE`.
   - El Worker realiza consultas FIFO (First-In, First-Out) a la base de datos SQLite para extraer lotes de alertas persistidas (ej. 10 alertas por lote).
   - Envía los lotes a AWS SNS.
   - **Garantía de Entrega At-Least-Once:** Una fila de la base de datos local solo es borrada (`DELETE`) una vez que el cliente SDK de AWS devuelve un código de respuesta HTTP `200` y el identificador de mensaje único (`MessageId`) emitido por AWS SNS.

---

## ☁️ Fase 1: Configuración de la Nube (AWS)

### Paso 1.1: Configuración de AWS SNS (Simple Notification Service)

AWS SNS procesará las alertas de seguridad entrantes desde la Raspberry Pi y las distribuirá simultáneamente.

1. **Creación del Tópico:**
   - Vaya a la consola de AWS SNS y seleccione **Topics** -> **Create topic**.
   - Tipo: **Standard** (Estándar).
     - *Justificación:* Los tópicos estándar ofrecen un rendimiento teóricamente ilimitado de publicaciones por segundo. Además, permite suscripciones directas de correo electrónico, lo cual no es compatible nativamente con tópicos FIFO.
   - Nombre: `security-anomalous-logs`.
   - Nombre para mostrar (Display Name): `SEC-ALERT`.
2. **Suscripción de Correo Electrónico:**
   - Dentro del tópico creado, haga clic en **Create subscription**.
   - Protocolo: **Email**.
   - Endpoint: Dirección de correo electrónico del administrador (ej. `admin-seguridad@empresa.com`).
   - Clic en **Create subscription**.
   - **Flujo de Confirmación:** AWS enviará un correo electrónico al endpoint indicado. El administrador de red o seguridad **debe hacer clic en el enlace "Confirm subscription"** para que el estado de la suscripción cambie de `PendingConfirmation` a `Confirmed` y empiece a recibir notificaciones.

### Paso 1.2: Configuración de AWS SQS (Simple Queue Service)

La cola SQS retiene temporalmente las alertas para su consumo asíncrono por parte de la aplicación web Backend.

1. **Creación de la Cola:**
   - Diríjase a la consola de AWS SQS -> **Create queue**.
   - Tipo: **Standard Queue** (Cola Estándar).
   - Nombre: `security-alerts-processing-queue`.
   - Parámetros de Configuración por defecto:
     - **Visibility Timeout:** `30 seconds` (tiempo que tiene el backend para procesar y borrar la alerta).
     - **Message Retention Period:** `4 days`.
     - **Receive Message Wait Time:** `20 seconds` (activa Long Polling).
2. **Suscripción de la Cola al Tópico SNS (Patrón Fan-out):**
   - En la consola de SQS, seleccione la cola creada.
   - En la pestaña **SNS subscriptions**, elija **Subscribe to Amazon SNS topic**.
   - Seleccione el ARN del tópico creado anteriormente (`arn:aws:sns:us-east-1:123456789012:security-anomalous-logs`).
   - Guarde los cambios.
3. **Política de Acceso de la Cola SQS:**
   - Reemplace la política de acceso de la cola para permitir explícitamente la acción `sqs:SendMessage` condicionada al ARN del tópico de origen:

```json
{
  "Version": "2012-10-17",
  "Id": "AllowSNSToPublishToSQS",
  "Statement": [
    {
      "Sid": "Allow-SNS-SendMessage",
      "Effect": "Allow",
      "Principal": {
        "Service": "sns.amazonaws.com"
      },
      "Action": "sqs:SendMessage",
      "Resource": "arn:aws:sqs:us-east-1:123456789012:security-alerts-processing-queue",
      "Condition": {
        "ArnEquals": {
          "aws:SourceArn": "arn:aws:sns:us-east-1:123456789012:security-anomalous-logs"
        }
      }
    }
  ]
}
```

### Paso 1.3: Seguridad y Credenciales (IAM)

La Raspberry Pi física corre en un ambiente local expuesto a manipulación, por lo que nunca debe poseer credenciales administrativas o excesivas.

1. **Creación del Usuario IAM:**
   - Vaya a la consola de AWS IAM -> **Users** -> **Create user**.
   - Nombre de usuario: `rpi-edge-detector`.
   - No proporcione acceso a la consola de administración de AWS.
2. **Asignación de Política de Privilegio Mínimo (Inline Policy):**
   - En la sección de permisos, elija **Create inline policy**.
   - Defina el permiso utilizando el editor JSON, restringiendo al usuario únicamente a realizar la acción de publicación al recurso del tópico SNS específico:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "AllowPublishToSpecificSNSTopic",
            "Effect": "Allow",
            "Action": "sns:Publish",
            "Resource": "arn:aws:sns:us-east-1:123456789012:security-anomalous-logs"
        }
    ]
}
```

---

## 🛠️ Fase 2: Configuración en la Raspberry Pi (Nodo de Borde)

### Paso 2.1: Actualización e Instalación de Dependencias del Sistema
Actualice los repositorios del sistema e instale el gestor de paquetes de Python, soporte para entornos virtuales y el motor de base de datos SQLite para caché offline.

```bash
sudo apt update
sudo apt install -y python3-pip python3-venv sqlite3
```

### Paso 2.2: Creación de Usuario Dedicado y Directorios
Por seguridad, cree un usuario dedicado sin privilegios de shell interactivo para ejecutar el agente de detección. Del mismo modo, cree y configure los permisos de los directorios de trabajo.

```bash
sudo useradd -m -s /bin/false anomaly_agent
sudo mkdir -p /opt/anomaly_detector /opt/models
sudo chown -R anomaly_agent:anomaly_agent /opt/anomaly_detector /opt/models
```

### Paso 2.3: Configuración del Entorno Virtual de Python
Cree un entorno virtual de Python bajo la cuenta del usuario de servicio e instale las dependencias de análisis numérico, manipulación de datos e inferencia con ONNX Runtime.

```bash
sudo -u anomaly_agent python3 -m venv /opt/anomaly_detector/venv
sudo -u anomaly_agent /opt/anomaly_detector/venv/bin/pip install onnxruntime pandas numpy
```

### Paso 2.4: Script de Inferencia Principal (`main.py`)
Implemente el script principal de inferencia que levanta el servidor TCP, realiza el preprocesamiento de características en tiempo real y ejecuta la predicción mediante el modelo ONNX.

> [!IMPORTANT]
> Guarde el siguiente código exactamente en el archivo `/opt/anomaly_detector/main.py`.

```python
import asyncio
import logging
import sqlite3
import os
import json
import time
import random
import re
import numpy as np
import pandas as pd
import boto3
import onnxruntime as ort  # Cambiado joblib por onnxruntime
from collections import deque
from botocore.exceptions import BotoCoreError, ClientError

# --- CONFIGURACIÓN GENERAL ---
DB_PATH = "/opt/anomaly_detector/cache_alertas.db"
PORT = 5044
BUFFER_MAX_SIZE = 10000 
BACKPRESSURE_THRESHOLD = int(BUFFER_MAX_SIZE * 0.85) 
AWS_SNS_ARN = "arn:aws:sns:us-east-1:123456789012:security-anomalous-logs" 

# NUEVA RUTA DEL MODELO ONNX EN TU RASPBERRY PI
RUTA_MODELO = "/opt/anomaly_detector/logguardian_isolation_forest.onnx"

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

log_buffer = asyncio.Queue(maxsize=BUFFER_MAX_SIZE)
system_status = {"ONLINE": True}

# Variables Globales de IA que se cargarán en main()
SESSION_ONNX = None  # Reemplaza a MODELO_IA
HISTORIAL_LOGS = None

# --- PARSER Y REGLAS AUXILIARES ---
LOG_PATTERN = re.compile(
    r'^(?P<Month>\w{3})\s+'
    r'(?P<Day>\d{1,2})\s+'
    r'(?P<Time>\d{2}:\d{2}:\d{2})\s+'
    r'(?P<Host>\S+)\s+'
    r'(?P<Process>[^:\[]+?)'
    r'(?:\\[(?P<PID>\d+)\\])?:\\s*'
    r'(?P<MessageContent>.*)$'
)

MONTH_MAP = {
    'Jan': 1, 'Feb': 2, 'Mar': 3, 'Apr': 4, 'May': 5, 'Jun': 6,
    'Jul': 7, 'Aug': 8, 'Sep': 9, 'Oct': 10, 'Nov': 11, 'Dec': 12
}

class HistorialTemporalLogs:
    def __init__(self, anio_base=2023):
        self.anio_actual = anio_base
        self.ultimo_mes = None
        self.ultimo_timestamp = None
        self.mensajes_recientes = deque()
        self.procesos_recientes = deque()

    def construir_timestamp(self, month, day, time_str):
        mes_num = MONTH_MAP.get(str(month))
        if mes_num is None:
            return pd.NaT

        if self.ultimo_mes is not None and mes_num < self.ultimo_mes:
            self.anio_actual += 1

        timestamp = pd.to_datetime(
            f'{self.anio_actual} {month} {day} {time_str}',
            format='%Y %b %d %H:%M:%S',
            errors='coerce'
        )
        if not pd.isna(timestamp):
            self.ultimo_mes = mes_num
        return timestamp

    def calcular_delta_y_actualizar(self, timestamp):
        if self.ultimo_timestamp is None or pd.isna(timestamp):
            delta_time = np.nan
            has_previous = 0
            if not pd.isna(timestamp):
                self.ultimo_timestamp = timestamp
            return delta_time, has_previous

        delta_time = (timestamp - self.ultimo_timestamp).total_seconds()
        if delta_time < 0:
            return np.nan, 0

        self.ultimo_timestamp = timestamp
        return float(delta_time), 1

    def contar_mensaje_reciente(self, contenido, timestamp):
        if pd.isna(timestamp):
            return np.nan

        limite = timestamp - pd.Timedelta(seconds=60)
        while self.mensajes_recientes and self.mensajes_recientes[0][0] < limite:
            self.mensajes_recientes.popleft()

        conteo = sum(1 for ts, msg in self.mensajes_recientes if msg == contenido)
        self.mensajes_recientes.append((timestamp, contenido))
        return conteo

    def contar_proceso_reciente(self, proceso, timestamp):
        if pd.isna(timestamp):
            return np.nan

        limite = timestamp - pd.Timedelta(seconds=60)
        while self.procesos_recientes and self.procesos_recientes[0][0] < limite:
            self.procesos_recientes.popleft()

        conteo = sum(1 for ts, proc in self.procesos_recientes if proc == proceso)
        self.procesos_recientes.append((timestamp, proceso))
        return conteo

def parse_log_message(log_message):
    match = LOG_PATTERN.match(str(log_message).strip())
    if not match:
        return {
            'Month': np.nan, 'Day': np.nan, 'Time': np.nan,
            'Host': 'desconocido', 'Process': 'desconocido',
            'PID': np.nan, 'MessageContent': str(log_message)
        }
    datos = match.groupdict()
    datos['Process'] = str(datos['Process']).strip()
    return datos

def clasificar_log_por_reglas(mensaje):
    texto = str(mensaje).lower().strip()
    patrones_falla = ['alert exited abnormally', 'exited abnormally', 'kernel panic', 'segfault', 'fatal error', 'failure registering', 'filesystem error']
    patrones_anomalos = ['authentication failure', 'check pass; user unknown', 'user unknown', 'invalid user', 'illegal user', 'failed password']
    patrones_normales = ['session opened', 'session closed', 'startup succeeded', 'shutdown succeeded', 'restart.', 'creating device node', 'removing device node', 'registered new driver']

    if any(patron in texto for patron in patrones_falla): return 'Falla'
    if any(patron in texto for patron in patrones_anomalos): return 'Anómalo'
    if any(patron in texto for patron in patrones_normales): return 'Normal'
    return 'No clasificado'

# --- PIPELINE DE PREDICCIÓN INTEGRADO (CON ONNX CORREGIDO) ---
def procesar_e_inferir_single_log(log_line):
    """
    Función síncrona que ejecuta el procesamiento y la inferencia ONNX.
    Corre dentro del executor para proteger el Event Loop de Asyncio.
    """
    global SESSION_ONNX, HISTORIAL_LOGS
    
    # 1. Parsing y extracción temporal
    datos = parse_log_message(log_line)
    timestamp = HISTORIAL_LOGS.construir_timestamp(datos['Month'], datos['Day'], datos['Time'])
    delta_time, has_previous = HISTORIAL_LOGS.calcular_delta_y_actualizar(timestamp)
    
    if pd.isna(timestamp):
        hour_decimal = np.nan
        day_of_week = np.nan
    else:
        hour_decimal = timestamp.hour + timestamp.minute / 60 + timestamp.second / 3600
        day_of_week = timestamp.dayofweek

    time_sin = np.sin(2 * np.pi * hour_decimal / 24) if not pd.isna(hour_decimal) else np.nan
    time_cos = np.cos(2 * np.pi * hour_decimal / 24) if not pd.isna(hour_decimal) else np.nan
    day_sin = np.sin(2 * np.pi * day_of_week / 7) if not pd.isna(day_of_week) else np.nan
    day_cos = np.cos(2 * np.pi * day_of_week / 7) if not pd.isna(day_of_week) else np.nan

    # 2. Ingeniería de Características Faltantes
    contenido = str(datos['MessageContent'])
    msg_length = len(contenido)
    
    digit_count = sum(c.isdigit() for c in contenido)
    digit_ratio_calc = (digit_count / msg_length if msg_length > 0 else 0.0)
    
    uppercase_count = sum(c.isupper() for c in contenido)
    uppercase_ratio_calc = (uppercase_count / msg_length if msg_length > 0 else 0.0)
    
    msg_has_ip_calc = (1 if re.search(r'\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b', contenido) else 0)
    
    msg_freq_60s_calc = HISTORIAL_LOGS.contar_mensaje_reciente(contenido, timestamp)
    process_freq_60s_calc = HISTORIAL_LOGS.contar_proceso_reciente(datos['Process'], timestamp)

    # Rellenar NaNs con 0.0 para estabilidad del tensor
    delta_time_clean = 0.0 if np.isnan(delta_time) else float(delta_time)
    time_sin_clean = 0.0 if np.isnan(time_sin) else float(time_sin)
    time_cos_clean = 0.0 if np.isnan(time_cos) else float(time_cos)
    day_sin_clean = 0.0 if np.isnan(day_sin) else float(day_sin)
    day_cos_clean = 0.0 if np.isnan(day_cos) else float(day_cos)
    msg_freq_clean = 0.0 if np.isnan(msg_freq_60s_calc) else float(msg_freq_60s_calc)
    proc_freq_clean = 0.0 if np.isnan(process_freq_60s_calc) else float(process_freq_60s_calc)

    # 3. Preparación de Inputs para ONNX Runtime (Ajustado a las 3085 dimensiones del modelo)
    features_lista = [
        delta_time_clean,
        float(has_previous),
        time_sin_clean,
        time_cos_clean,
        day_sin_clean,
        day_cos_clean,
        float(msg_length),
        float(digit_ratio_calc),
        msg_freq_clean,
        float(msg_has_ip_calc),
        float(uppercase_ratio_calc),
        proc_freq_clean
    ]
    
    # 1. Crear un vector base de ceros con la dimensión exacta esperada por el modelo (3085)
    total_features_esperadas = 3085
    features_completas = np.zeros(total_features_esperadas, dtype=np.float32)
    
    # 2. Copiar nuestras 12 características numéricas al inicio del vector
    # (Asumiendo el orden estándar del ColumnTransformer en el pipeline original)
    features_completas[:len(features_lista)] = features_lista
    
    # 3. Expandir a matriz bidimensional (1, 3085) requerida por ONNX
    input_tensor = np.array([features_completas], dtype=np.float32)
    inputs_onnx = {'input': input_tensor}

    # 4. Inferencia con ONNX Runtime
    outputs = SESSION_ONNX.run(None, inputs_onnx)
    pred_iforest = outputs[0][0]
    
    # Manejo dinámico del formato del clasificador (Isolation Forest: -1 es anomalía, Random Forest: 1 es anomalía)
    if isinstance(pred_iforest, str):
        if_class = pred_iforest
    else:
        if_class = 'Anómalo' if pred_iforest in [-1, 1] else 'Normal'

    # Extracción segura de la probabilidad o métrica de decisión
    anomaly_score = 0.0
    if len(outputs) > 1:
        try:
            if isinstance(outputs[1][0], dict):
                anomaly_score = outputs[1][0].get('Anómalo', outputs[1][0].get(1, 0.0))
            else:
                anomaly_score = float(outputs[1][0])
        except Exception:
            pass

    # 5. Evaluación de reglas semánticas
    rule_class = clasificar_log_por_reglas(contenido)
    
    # 6. Lógica de decisión combinada (Prioridades)
    if rule_class == 'Falla':
        clasificacion_final = 'Falla'
    elif rule_class == 'Anómalo' or if_class == 'Anómalo':
        clasificacion_final = 'Anómalo'
    else:
        clasificacion_final = 'Normal'

    # 7. Si es un evento de interés, estructuramos la alerta
    if clasificacion_final in ['Anómalo', 'Falla']:
        return {
            "alerta": f"Log catalogado como [{clasificacion_final}] por LogGuardian AI",
            "log_crudo": log_line,
            "timestamp_deteccion": time.time(),
            "nodo_borde": "RaspberryPi-Edge-01",
            "detalles_ia": {
                "if_class": if_class,
                "rule_class": rule_class,
                "anomaly_score": float(anomaly_score),
                "delta_time": float(delta_time) if not np.isnan(delta_time) else None,
                "has_previous_event": int(has_previous)
            }
        }
    return None

# --- BASES DE DATOS Y RED ---
def init_local_db():
    logging.info("Inicializando Base de Datos local SQLite...")
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("PRAGMA journal_mode = WAL;")
    cursor.execute("PRAGMA synchronous = NORMAL;")
    cursor.execute("PRAGMA temp_store = MEMORY;")
    cursor.execute("PRAGMA wal_autocheckpoint = 1000;")
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS alertas_cache (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload TEXT,
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    conn.close()

def guardar_alerta_local(payload):
    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute("INSERT INTO alertas_cache (payload) VALUES (?)", (json.dumps(payload),))
        conn.commit()
        conn.close()
        logging.warning("Alerta resguardada localmente en SQLite por estado OFFLINE.")
    except Exception as e:
        logging.error(f"Error crítico al guardar en SQLite: {e}")

async def handle_client(reader, writer):
    try:
        while True:
            data = await reader.readline()
            if not data: break
            line = data.decode('utf-8').strip()
            if not line: continue

            if log_buffer.qsize() >= BACKPRESSURE_THRESHOLD:
                logging.warning(f"Buffer al {log_buffer.qsize()}/{BUFFER_MAX_SIZE}. Aplicando Backpressure...")
                while log_buffer.qsize() > int(BUFFER_MAX_SIZE * 0.5):
                    await asyncio.sleep(0.5)

            try:
                log_buffer.put_nowait(line)
            except asyncio.QueueFull:
                logging.error("Buffer RAM saturado por completo. Pérdida de eventos inminente.")
    except Exception as e:
        logging.error(f"Error en la sesión de lectura TCP: {e}")
    finally:
        writer.close()
        await writer.wait_closed()

async def start_tcp_server():
    server = await asyncio.start_server(handle_client, '0.0.0.0', PORT)
    logging.info(f"Servidor TCP a la Lambda/Edge a la escucha en el puerto {PORT}...")
    async with server:
        await server.serve_forever()

# --- INFERENCE WORKER ---
async def inference_worker():
    logging.info("Iniciando Hilo de Inferencia de LogGuardian AI (ONNX Runtime)...")
    loop = asyncio.get_running_loop()
    while True:
        log_line = await log_buffer.get()
        
        # Ejecutamos en el executor para no colgar el Loop de Asyncio con la CPU de la Raspberry Pi
        alerta = await loop.run_in_executor(None, procesar_e_inferir_single_log, log_line)
        
        if alerta:
            logging.info(f"¡Anomalía crítica de Seguridad detectada! Tipo: {alerta['detalles_ia']['if_class']}")
            if system_status["ONLINE"]:
                asyncio.create_task(despachar_alerta(alerta))
            else:
                guardar_alerta_local(alerta)
                
        log_buffer.task_done()

# --- TRABAJADORES BACKGROUND ---
async def despachar_alerta(alerta_payload):
    loop = asyncio.get_running_loop()
    try:
        def _publish():
            sns_client = boto3.client('sns')
            sns_client.publish(
                TopicArn=AWS_SNS_ARN,
                Message=json.dumps(alerta_payload),
                Subject="ALERTA: Log Guardian AI detectó comportamiento anómalo"
            )
        await loop.run_in_executor(None, _publish)
        return True
    except (BotoCoreError, ClientError) as e:
        logging.error(f"Fallo en la publicación a AWS SNS: {e}")
        system_status["ONLINE"] = False
        guardar_alerta_local(alerta_payload)
        return False

async def background_forwarder_worker():
    logging.info("Iniciando Background Forwarder Worker (Store-and-Forward)...")
    loop = asyncio.get_running_loop()
    T_base, T_max, attempt = 5, 300, 0

    while True:
        if not system_status["ONLINE"]:
            try:
                def _check_conn():
                    sns = boto3.client('sns')
                    sns.list_subscriptions_by_topic(TopicArn=AWS_SNS_ARN)
                await loop.run_in_executor(None, _check_conn)
                logging.info("Conectividad con AWS restablecida. Vaciando caché SQLite...")
                system_status["ONLINE"] = True
                attempt = 0
            except Exception:
                attempt += 1
                wait_time = min(T_max, T_base * (2 ** attempt)) + random.uniform(0, 2)
                await asyncio.sleep(wait_time)
                continue

        if system_status["ONLINE"]:
            conn = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()
            cursor.execute("SELECT id, payload FROM alertas_cache ORDER BY id ASC LIMIT 10")
            rows = cursor.fetchall()
            if rows:
                for row in rows:
                    row_id, payload_str = row
                    payload = json.loads(payload_str)
                    exito = await despachar_alerta_en_vaciado(payload)
                    if exito:
                        cursor.execute("DELETE FROM alertas_cache WHERE id = ?", (row_id,))
                conn.commit()
            conn.close()
            
        await asyncio.sleep(5)

async def despachar_alerta_en_vaciado(alerta_payload):
    loop = asyncio.get_running_loop()
    try:
        def _publish():
            boto3.client('sns').publish(
                TopicArn=AWS_SNS_ARN,
                Message=json.dumps(alerta_payload),
                Subject="ALERTA COMPENSADA: Recuperación de Logs Fuera de Línea"
            )
        await loop.run_in_executor(None, _publish)
        return True
    except Exception:
        system_status["ONLINE"] = False
        return False

# --- ENTRADA PRINCIPAL ---
async def main():
    global SESSION_ONNX, HISTORIAL_LOGS
    
    init_local_db()
    HISTORIAL_LOGS = HistorialTemporalLogs()
    
    logging.info(f"Cargando modelo ONNX desde: {RUTA_MODELO}...")
    if not os.path.exists(RUTA_MODELO):
        logging.critical(f"No se encontró el archivo ONNX en {RUTA_MODELO}. El script se detendrá.")
        return
        
    # Inicializar sesión de ONNX Runtime optimizada para CPU de Raspberry Pi
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 2  # Limitar hilos para evitar saturar cores de la Pi
    SESSION_ONNX = ort.InferenceSession(RUTA_MODELO, opts)
    logging.info("Modelo ONNX cargado exitosamente en RAM mediante ONNX Runtime.")

    await asyncio.gather(
        start_tcp_server(),
        inference_worker(),
        background_forwarder_worker()
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Pipeline LogGuardian apagado de forma ordenada.")
```

Una vez creado el archivo, asigne al usuario `anomaly_agent` la propiedad del script:

```bash
sudo chown anomaly_agent:anomaly_agent /opt/anomaly_detector/main.py
```

### Paso 2.5: Configuración del Archivo de Entorno de AWS
Configure las credenciales de AWS SNS requeridas por el pipeline en un archivo seguro de entorno.

Configure el archivo `/etc/security/anomaly-detector.env` mediante:
```bash
sudo nano /etc/security/anomaly-detector.env
```

Añada las siguientes variables dentro del archivo:
```text
AWS_ACCESS_KEY_ID=TU_ACCESS_KEY_ID_AQUI
AWS_SECRET_ACCESS_KEY=TU_SECRET_ACCESS_KEY_AQUI
AWS_DEFAULT_REGION=us-east-1
```

> [!CAUTION]
> Asegure los permisos del archivo de entorno para que solo el propietario y el superusuario puedan leerlo.

```bash
sudo chown anomaly_agent:anomaly_agent /etc/security/anomaly-detector.env
sudo chmod 600 /etc/security/anomaly-detector.env
```

### Paso 2.6: Creación del Servicio Systemd
Para garantizar que el detector de anomalías se inicie automáticamente con el sistema y se recupere ante posibles fallos, defina un servicio Systemd.

Abra el editor del servicio:
```bash
sudo nano /etc/systemd/system/log-anomaly-detector.service
```

Pegue la siguiente configuración:
```ini
[Unit]
Description=Servicio de Inferencia de Logs Anómalos en el Borde
After=network.target

[Service]
Type=simple
User=anomaly_agent
Group=anomaly_agent
WorkingDirectory=/opt/anomaly_detector
EnvironmentFile=/etc/security/anomaly-detector.env
ExecStart=/opt/anomaly_detector/venv/bin/python3 /opt/anomaly_detector/main.py
Restart=always
RestartSec=5s

# Ajustes de rendimiento y límites
LimitNOFILE=65536
Nice=-5

[Install]
WantedBy=multi-user.target
```

Habilite e inicie el servicio recién creado:
```bash
sudo systemctl daemon-reload
sudo systemctl enable log-anomaly-detector.service
sudo systemctl start log-anomaly-detector.service
```

### Paso 2.7: Verificación del Funcionamiento del Servicio
Puede monitorizar en tiempo real el registro y salida estándar del servicio para confirmar que se ha iniciado correctamente sin errores de ejecución.

```bash
sudo journalctl -u log-anomaly-detector.service -f -n 50
```

---

## 🖥️ Fase 3: Configuración del Emisor (Máquina Virtual Linux)

Este componente simula la generación de tráfico y envío de logs hacia el servicio detector en la Raspberry Pi a través de sockets TCP.

### Paso 3.1: Creación del Espacio de Trabajo
Cree un directorio para el simulador y acceda a él:

```bash
mkdir -p ~/simulador_logs
cd ~/simulador_logs
```

### Paso 3.2: Archivo de Logs de Origen
Cree un archivo de texto con un conjunto representativo de logs que se enviarán a la Raspberry Pi.

Abra el editor:
```bash
nano logs_origen.txt
```

Añada las siguientes líneas de log de prueba:
```text
Jun 14 15:16:01 combo sshd(pam_unix)[19939]: authentication failure; logname= uid=0 euid=0 tty=NODEVssh ruser= rhost=218.188.2.4 
Jun 14 15:16:02 combo sshd(pam_unix)[19937]: check pass; user unknown
Jun 14 15:16:02 combo sshd(pam_unix)[19937]: authentication failure; logname= uid=0 euid=0 tty=NODEVssh ruser= rhost=218.188.2.4 
Jun 15 02:04:59 combo sshd(pam_unix)[20882]: authentication failure; logname= uid=0 euid=0 tty=NODEVssh ruser= rhost=220-135-151-1.hinet-ip.hinet.net  user=root
Jun 15 02:04:59 combo sshd(pam_unix)[20884]: authentication failure; logname= uid=0 euid=0 tty=NODEVssh ruser= rhost=220-135-151-1.hinet-ip.hinet.net  user=root
```

### Paso 3.3: Script del Emisor (`emisor.py`)
Implemente el script Python que leerá continuamente el archivo de log de prueba y transmitirá línea por línea a la Raspberry Pi con reintentos automáticos en caso de pérdida de conexión.

Abra el archivo:
```bash
nano emisor.py
```

Añada el código del emisor:
```python
import socket
import time
import sys

# --- CONFIGURACIÓN DEL EMISOR ---
# !!! REEMPLAZA ESTA IP CON LA IP REAL DE TU RASPBERRY PI !!!
RASPBERRY_PI_IP = "192.168.1.150" 
PORT = 5044
LOG_FILE_PATH = "logs_origen.txt"
INTERVALO_SEGUNDOS = 5.0

def conectar_con_raspberry():
    """Intenta establecer conexión TCP con la Raspberry Pi con reintentos."""
    while True:
        try:
            print(f"[*] Intentando conectar con la Raspberry Pi en {RASPBERRY_PI_IP}:{PORT}...")
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            # Configurar un timeout para la conexión inicial
            s.settimeout(10)
            s.connect((RASPBERRY_PI_IP, PORT))
            # Quitar el timeout una vez conectado para el stream continuo
            s.settimeout(None)
            print("[+] ¡Conexión establecida con éxito!")
            return s
        except (socket.error, socket.timeout) as e:
            print(f"[-] No se pudo conectar: {e}. Reintentando en 5 segundos...")
            time.sleep(5)

def enviar_logs_simulados():
    sock = conectar_con_raspberry()
    
    try:
        while True:
            print(f"[*] Abriendo archivo '{LOG_FILE_PATH}' para iniciar transmisión...")
            with open(LOG_FILE_PATH, "r", encoding="utf-8") as archivo:
                for linea in archivo:
                    linea_limpia = linea.strip()
                    
                    # Saltar líneas vacías si las hay
                    if not linea_limpia:
                        continue
                    
                    # Preparar el payload agregando el salto de línea para que el 
                    # reader.readline() de la Raspberry Pi sepa dónde termina el log.
                    payload = f"{linea_limpia}\n"
                    
                    while True:
                        try:
                            # Enviar la trampa de bytes por el socket
                            sock.sendall(payload.encode('utf-8'))
                            print(f"[ENVIO] {linea_limpia}")
                            break # Exito en el envío, romper bucle de reintento de línea
                        except (socket.error, BrokenPipeError):
                            print("\n[-] Se perdió la conexión con la Raspberry Pi a mitad del envío.")
                            sock.close()
                            # Reconectar y mantener la misma línea para no perderla en la simulación
                            sock = conectar_con_raspberry()
                    
                    # Retraso controlado pedido de 5 segundos
                    time.sleep(INTERVALO_SEGUNDOS)
                    
            print("[*] Se llegó al final del archivo de logs. Reiniciando bucle de lectura (Loop)...")
            time.sleep(2)
            
    except KeyboardInterrupt:
        print("\n[-] Simulación detenida por el usuario.")
    finally:
        sock.close()
        print("[*] Socket cerrado de manera ordenada.")

if __name__ == "__main__":
    # Verificación de que el archivo existe antes de arrancar
    try:
        with open(LOG_FILE_PATH, "r") as f:
            pass
    except FileNotFoundError:
        print(f"[-] Error: No se encontró el archivo '{LOG_FILE_PATH}' en el directorio actual.")
        sys.exit(1)

    enviar_logs_simulados()
```

### Paso 3.4: Ejecución de la Simulación
Por último, ejecute el emisor para enviar los logs estructurados y verificar cómo el servicio en el borde los procesa e infiere con el modelo ONNX.

```bash
python3 emisor.py
```
