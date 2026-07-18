# Guía de Implementación: Pipeline de Detección de Logs Anómalos en Tiempo Real con IA en el Borde y Notificación en la Nube (AWS)

Esta guía técnica proporciona los pasos y especificaciones de arquitectura necesarios para implementar un pipeline robusto, escalable y tolerante a fallos para la detección e informe de logs anómalos. El sistema procesa los datos en el borde (Edge Computing) y propaga las alertas de manera eficiente y segura hacia la nube.

---

## 1. Introducción y Arquitectura del Sistema

El pipeline de datos está diseñado bajo el principio de **Edge Intelligence**. El procesamiento pesado de detección e inferencia de anomalías se realiza en la red local (borde) a través de una Raspberry Pi, enviando a la nube únicamente las alertas validadas. Esto minimiza el consumo de ancho de banda, reduce significativamente los costos de almacenamiento/procesamiento en AWS y garantiza la privacidad de los logs crudos que no presentan comportamiento anómalo.

### Flujo de Datos General

1. **VM Linux Local:** Monitorea y recolecta los logs del sistema, transmitiéndolos en tiempo real a la Raspberry Pi a través de la red local mediante un protocolo de red TCP.
2. **Raspberry Pi (Inferencia en el Borde):** Recibe el flujo de datos por medio de un listener asíncrono en memoria, preprocesa los datos, ejecuta el modelo de IA empaquetado y, en caso de anomalía, genera una alerta estructurada.
3. **Caché Local e Hilo de Control:** Si la conexión a Internet está disponible, la alerta se despacha de inmediato; de lo contrario, se almacena en una caché local híbrida optimizada para preservar la vida útil de la tarjeta MicroSD.
4. **AWS SNS (Topic de Alertas):** Recibe la alerta desde la Raspberry Pi y realiza una distribución *Fan-out*.
5. **Canales de Suscripción (Fan-out):**
   - **Correo Electrónico:** Envío directo e inmediato de notificaciones críticas al administrador de seguridad.
   - **AWS SQS:** Cola de mensajería estándar para la ingesta asíncrona de alertas.
6. **Backend de Aplicación Web:** Consume los mensajes de AWS SQS mediante *Long Polling* y actualiza el Dashboard web de monitoreo en tiempo real (vía WebSockets o SSE).

### Diagrama de la Arquitectura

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

## 2. Configuración de la Máquina Virtual (VM) Linux Emisor

El origen de los logs es una Máquina Virtual Linux (como Ubuntu Server o Debian). Esta sección detalla la configuración de red y el agente de reenvío de logs.

### 2.1. Configuración de Red de la VM

Para que la VM pueda comunicarse directamente con la Raspberry Pi en la red local (LAN) sin requerir ruteo complejo o VPNs intermedias:

1. **Cambio de Modo de Red (Hipervisor):**
   - En la configuración de la VM dentro de su hipervisor (VirtualBox, VMware, KVM), cambie el adaptador de red de **NAT** a **Bridge / Adaptador Puente**.
   - Seleccione la interfaz de red física del host que está conectada a la red local (Ethernet o Wi-Fi).
   - **Justificación:** El modo NAT aísla la VM en una subred privada controlada por el hipervisor con traducción de direcciones (NAT), impidiendo la visibilidad directa. El modo Bridge conecta la interfaz virtual directamente a la red física, permitiendo que la VM adquiera una IP provista por el servidor DHCP de la LAN (ej. en el rango `192.168.1.0/24`), quedando en el mismo dominio de difusión que la Raspberry Pi.

2. **Asignación de IP en la Red Local:**
   - Configure una IP estática en la Raspberry Pi o aplique una reserva DHCP en el enrutador local apuntando a su dirección MAC. Esto garantiza que la IP de destino de los logs no cambie. (Para fines de este documento, asumiremos que la IP fija de la Raspberry Pi es `192.168.1.150`).

### 2.2. Instalación y Configuración del Agente Ligero (Filebeat)

Para la recolección y el envío eficiente de logs se recomienda **Filebeat** de Elastic, debido a su bajo consumo de recursos (CPU/RAM) y su soporte nativo para el manejo de caídas de conexión en el receptor.

#### Estructura del Archivo de Configuración (`/etc/filebeat/filebeat.yml`)

Configure el recolector para leer los logs de interés y enviarlos al puerto de escucha TCP de la Raspberry Pi:

```yaml
# ============================== Filebeat Inputs ===============================
filebeat.inputs:
- type: log
  enabled: true
  paths:
    - /var/log/syslog
    - /var/log/auth.log
  fields:
    env: production
    host_origin: linux-vm-01

# ============================== Filebeat Queue ================================
# Buffer en memoria de la VM para almacenar logs si la Raspberry Pi no responde temporalmente.
queue.mem:
  events: 4096
  flush.min_events: 512
  flush.timeout: 5s

# ============================== Filebeat Outputs ===============================
# Deshabilitar salida de Elasticsearch y habilitar Logstash/TCP genérico hacia la Raspberry Pi.
output.logstash:
  hosts: ["192.168.1.150:5044"]
  worker: 1
  compression_level: 3
  backoff.init: 1s
  backoff.max: 60s
  ttl: 30s
```

#### Alternativa: Configuración Syslog Nativo (`rsyslog`)

Si no se desea instalar agentes adicionales en la VM, se puede utilizar el demonio nativo `rsyslog` configurando una regla de reenvío TCP:

1. Edite el archivo `/etc/rsyslog.conf` o cree un archivo en `/etc/rsyslog.d/50-forward.conf`.
2. Añada la siguiente directiva al final del archivo para desviar todos los logs del sistema (`*.*`) a través de una conexión TCP estable (indicado por el doble símbolo `@@`):
   ```text
   *.* @@192.168.1.150:5044
   ```
3. Reinicie el servicio: `sudo systemctl restart rsyslog`.

---

## 3. Configuración del Sistema en la Raspberry Pi (Entorno de Inferencia)

La Raspberry Pi actúa como el nodo de computación en el borde (Edge Computing Node), encargada de procesar las tramas de logs, estructurarlas y someterlas al modelo de IA local.

### 3.1. Requisitos del Sistema Operativo

- **Distribución Recomendada:** **Raspberry Pi OS Lite (64-bits)** (basada en Debian Bookworm).
- **Razones Técnicas:**
  - **Instrucciones de 64-bits:** Indispensable para habilitar la compatibilidad y optimización de rendimiento de los compiladores de IA en el borde (como TensorFlow Lite, ONNX Runtime o PyTorch Edge). La arquitectura ARM de 64 bits (`aarch64`) ofrece direccionamiento de memoria directa superior a 4 GB y permite el uso de instrucciones SIMD (Single Instruction Multiple Data) NEON optimizadas.
  - **Edición Lite (Sin interfaz gráfica):** Elimina el servidor de visualización (X11/Wayland), el entorno de escritorio y aplicaciones de usuario innecesarias. Esto libera más del 65% de la RAM base del sistema y ciclos críticos de CPU, destinándolos exclusivamente al motor de inferencia.

### 3.2. Ejecución del Modelo de IA Empaquetado (`.pks`)

El archivo `.pks` (Proprietary/Packed Kernel Store) contiene el modelo de clasificación/detección compilado para la arquitectura ARM y sus metadatos asociados.

#### Ciclo de Vida del Ejecutable y Configuración como Daemon (systemd)

Para garantizar la resiliencia en producción, la aplicación de inferencia local debe ejecutarse como un servicio del sistema en segundo plano. Esto permite el reinicio automático ante fallos del proceso u apagones del hardware.

Crear el archivo de unidad systemd en `/etc/systemd/system/log-anomaly-detector.service`:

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
ExecStart=/usr/local/bin/anomaly-runtime --model /opt/models/log_classifier.pks --port 5044 --buffer-size 1024
Restart=always
RestartSec=5s

# Ajustes de robustez y uso de recursos
LimitNOFILE=65536
CPUSchedulingPolicy=other
Nice=-5

[Install]
WantedBy=multi-user.target
```

*Nota de seguridad:* El servicio debe ejecutarse bajo un usuario sin privilegios de administrador (`anomaly_agent`), limitando su alcance en el sistema de archivos local en caso de explotación de vulnerabilidades en el código.

### 3.3. Configuración de un Buffer de Entrada No Bloqueante

Para evitar que el proceso de inferencia de la IA (que puede tomar varias decenas de milisegundos por trama de logs) degrade la recepción de red y provoque la pérdida de paquetes (packet loss) en la VM emisora, se implementa una arquitectura desacoplada basada en un **Buffer de Entrada asíncrono**:

```
[Red LAN: Puerto 5044] 
      │ (Tráfico TCP Entrante)
      ▼
┌────────────────────────────────────────────────────────┐
│ Raspberry Pi: Hilo / Corrutina Listener TCP            │
│  - Escucha conexiones en socket no bloqueante          │
│  - Lee bytes crudos y delimita líneas de logs         │
│  - Encola de inmediato en el Buffer de RAM             │
└─────────────────────────┬──────────────────────────────┘
                          │ (Push rápido sin procesar)
                          ▼
             ┌─────────────────────────┐
             │  Buffer de Memoria RAM  │ (Thread-Safe Queue)
             └────────────┬────────────┘
                          │ (Pull controlado)
                          ▼
┌────────────────────────────────────────────────────────┐
│ Raspberry Pi: Hilo Principal de Inferencia (IA)        │
│  - Extrae tramas de logs del Buffer                    │
│  - Normaliza/Vectoriza el texto                        │
│  - Ejecuta la inferencia sobre el modelo `.pks`       │
└────────────────────────────────────────────────────────┘
```

#### Lógica del Algoritmo de Recepción y Control de Flujo (Backpressure)

1. El socket TCP del puerto `5044` se gestiona mediante un modelo de I/O asíncrono (ej. Event loop con selectores epoll a nivel kernel).
2. El listener lee el stream de datos entrantes, corta las líneas de log mediante delimitadores `\n` y las añade a una estructura de datos de cola en memoria (Thread-safe Queue) de tamaño finito (ej. capacidad máxima de `10000` eventos).
3. **Mecanismo de Backpressure (Contrapresión):**
   - Si el hilo de inferencia de IA se ralentiza y el buffer de memoria alcanza el **85%** de su capacidad, el Listener TCP detiene temporalmente la lectura del socket local.
   - Esto causa que el buffer de transmisión TCP (TCP Receive Window) en la Raspberry Pi se llene, forzando al protocolo TCP del kernel a notificar al emisor (la VM Linux) que ralentice la velocidad de envío.
   - Filebeat en la VM detectará esta contrapresión y comenzará a almacenar los logs en su propia cola en memoria/disco local (`queue.mem`), evitando sobrecargar la memoria de la Raspberry Pi.

---

## 4. Estrategia de Caché Local y Tolerancia a Fallos en la Raspberry Pi

La tarjeta MicroSD en sistemas embebidos como la Raspberry Pi es sumamente propensa a fallas de corrupción si se somete a operaciones de escritura constantes (I/O intensivo). El pipeline de alertas debe estructurarse para proteger el hardware mientras garantiza la persistencia durante cortes de red.

### 4.1. Mecanismo de Almacenamiento en Caché Híbrida para Alertas Detección

Para evitar la degradación y el desgaste prematuro de las celdas flash de la MicroSD (debido a la amplificación de escritura), se implementa una **estrategia de caché híbrida en capas**:

1. **Primera Capa (Memoria RAM):**
   - Las alertas generadas por el módulo de IA no se guardan directamente en disco. Se agrupan temporalmente en un búfer en RAM estructurado como una lista de tamaño fijo.
2. **Segunda Capa (SQLite en modo WAL / Write-Ahead Logging):**
   - La persistencia física en base de datos ligera SQLite solo ocurre bajo tres condiciones específicas:
     - Pérdida de conectividad con AWS detectada por el despachador.
     - Llenado del búfer de memoria de alertas (ej. alcanza un umbral de 100 alertas sin transmitir).
     - Temporizador de seguridad (ej. han pasado 30 segundos sin persistencia y hay alertas huérfanas en memoria).

#### Optimización de la Base de Datos SQLite para MicroSD:

Para minimizar las escrituras físicas en disco, la conexión a la base de datos local SQLite debe configurarse con los siguientes parámetros de inicialización (`PRAGMAs`):

```sql
-- Habilita el modo Write-Ahead Log. Las escrituras van a un log secuencial rápido 
-- en lugar de modificar las páginas del archivo de base de datos directamente.
PRAGMA journal_mode = WAL;

-- Reduce la sincronización con el disco duro. En modo NORMAL, la base de datos 
-- sincroniza en puntos críticos seleccionados pero no bloquea la ejecución.
PRAGMA synchronous = NORMAL;

-- Almacena las tablas temporales e índices en la memoria RAM en lugar del disco.
PRAGMA temp_store = MEMORY;

-- Configura el tamaño máximo del archivo WAL en bytes antes de realizar un checkpoint automático.
PRAGMA wal_autocheckpoint = 1000;
```

*Recomendación Adicional de Sistema de Archivos:* Montar la partición de datos o el directorio temporal donde se almacena el archivo SQLite con las opciones `noatime` y `nodiratime` en `/etc/fstab` para evitar que el sistema operativo escriba en la tarjeta de memoria la fecha del último acceso cada vez que se lee el archivo.

### 4.2. Lógica de Reintentos (Store-and-Forward) y background worker

Para lograr tolerancia a fallas de comunicación con AWS, la transmisión de alertas se delega a un hilo de procesamiento secundario (*Background Worker*) que implementa el patrón **Store-and-Forward** (Almacenar y reenviar):

```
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

#### Detalles del Algoritmo del Dispatcher Worker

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
       T_wait = min(T_max, T_base * 2^attempt) + random_jitter
     - Valores sugeridos: T_base = 5s, T_max = 300s.
4. **Restablecimiento y Vaciado (Forwarding):**
   - Al detectar respuesta exitosa de red, el sistema cambia a estado `ONLINE`.
   - El Worker realiza consultas FIFO (First-In, First-Out) a la base de datos SQLite para extraer lotes de alertas persistidas (ej. 10 alertas por lote).
   - Envía los lotes a AWS SNS.
   - **Garantía de Entrega At-Least-Once:** Una fila de la base de datos local solo es borrada (`DELETE`) una vez que el cliente SDK de AWS devuelve un código de respuesta HTTP `200` y el identificador de mensaje único (`MessageId`) emitido por AWS SNS.

---

## 5. Infraestructura en la Nube (Amazon Web Services - AWS)

Esta sección cubre el aprovisionamiento técnico de los recursos de AWS requeridos y la configuración de seguridad bajo principios de mínimos privilegios.

### 5.1. Configuración de AWS SNS (Simple Notification Service)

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

### 5.2. Configuración de AWS SQS (Simple Queue Service)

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

### 5.3. Seguridad y Credenciales (IAM)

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

3. **Generación de Credenciales:**
   - Genere Access Keys de tipo "Application running outside AWS" para obtener:
     - `AWS_ACCESS_KEY_ID`
     - `AWS_SECRET_ACCESS_KEY`

4. **Configuración en la Raspberry Pi (Protección de Credenciales):**
   - **Prohibido:** Hardcoding (escribir las claves directamente en los scripts).
   - **Mecanismo de Inyección Seguro:**
     - Cree un archivo de configuración restringido para el daemon del sistema en la ruta `/etc/security/anomaly-detector.env`:
       ```bash
       AWS_ACCESS_KEY_ID=**********************
       AWS_SECRET_ACCESS_KEY=**********************
       AWS_DEFAULT_REGION=us-east-1
       ```
     - Restrinja los permisos de lectura a nivel de sistema operativo:
       ```bash
       sudo chown anomaly_agent:anomaly_agent /etc/security/anomaly-detector.env
       sudo chmod 600 /etc/security/anomaly-detector.env
       ```
     - Cuando el servicio systemd inicializa el agente de inferencia, inyecta de manera segura las variables directo en el proceso mediante la directiva `EnvironmentFile=/etc/security/anomaly-detector.env`.

---

## 6. Lógica de Consumo en la Aplicación Web (Backend)

La aplicación web de backend es responsable de leer las alertas de la cola SQS de AWS y presentarlas en el panel de control del usuario final.

### 6.1. Arquitectura del Consumidor: Long Polling vs. Short Polling

El backend de la aplicación implementa una estructura de consumidor en bucle (*Worker Pool* o *Event loop*) que consulta periódicamente la cola AWS SQS. Para garantizar la eficiencia, el backend debe implementar **Long Polling** en lugar de Short Polling.

| Métrica | Short Polling (Sondeo Corto) | Long Polling (Sondeo Largo) |
| :--- | :--- | :--- |
| **Tiempo de espera en API** | Retorna de inmediato (`WaitTimeSeconds = 0`). | Espera en el servidor de AWS (`WaitTimeSeconds = 20`). |
| **Consumo de API / Costos** | Muy alto. Se cobran millones de peticiones vacías. | Bajo. Solo se factura por peticiones que retornen datos o venzan tras 20s. |
| **Uso de CPU / Red** | Genera hilos activos y tráfico de red constante sin datos. | El hilo de red permanece suspendido en espera de datos. |
| **Latencia del Mensaje** | Puede haber demoras según el intervalo de descanso del bucle. | Prácticamente instantánea una vez el mensaje ingresa a la cola. |

### 6.2. Ciclo del Algoritmo de Consumo y Borrado Seguro

El backend debe procesar los mensajes asegurando la entrega unitaria y evitando duplicados accidentales:

```
[Bucle Infinito del Worker]
          │
          ▼
┌────────────────────────────────────────────────────────┐
│ Consultar AWS SQS: ReceiveMessage                      │
│ - WaitTimeSeconds = 20                                 │
│ - MaxNumberOfMessages = 10                             │
└─────────────────────────┬──────────────────────────────┘
                          │ (Espera activa / Bloqueo hasta 20s)
                          ▼
            ¿Se obtuvieron mensajes?
              ├── NO ──> [Reiniciar bucle de inmediato]
              └── SÍ
                    │
                    ▼
┌────────────────────────────────────────────────────────┐
│ Para cada mensaje del lote:                            │
│ 1. Leer metadata y cuerpo del mensaje (JSON)          │
│ 2. Extraer cuerpo embebido de la notificación SNS      │
│    (Envelope SNS)                                      │
└─────────────────────────┬──────────────────────────────┘
                          │
                          ▼
┌────────────────────────────────────────────────────────┐
│ Procesar el contenido de la alerta                     │
│ 1. Guardar en Base de Datos de Monitoreo               │
│ 2. Emitir evento WebSocket a clientes conectados       │
└─────────────────────────┬──────────────────────────────┘
                          │
                          ▼
┌────────────────────────────────────────────────────────┐
│ Confirmar y Borrar: DeleteMessage                      │
│ - Enviar unique ReceiptHandle de SQS                   │
│ - AWS SQS remueve el mensaje definitivamente           │
└─────────────────────────┬──────────────────────────────┘
                          │
                          ▼
          [Fin de Lote -> Reiniciar bucle]
```

#### Aspectos Clave de Implementación Técnica en el Consumidor:

1. **Desempaquetado del Mensaje (SNS Envelope):**
   - Cuando una cola SQS es suscrita a un tópico SNS, los mensajes enviados por SNS a la cola llegan envueltos en una estructura JSON adicional.
   - El consumidor debe leer la propiedad `Body` del mensaje SQS principal, parsearla como un objeto JSON y luego extraer la propiedad `Message` interna, la cual contiene el payload JSON original emitido por la Raspberry Pi.
2. **Borrado Seguro mediante `ReceiptHandle`:**
   - La recuperación de un mensaje desde SQS no lo borra automáticamente de la cola. AWS SQS oculta el mensaje de forma temporal durante la ventana de tiempo del **Visibility Timeout** (ej. 30 segundos).
   - El backend debe invocar obligatoriamente la llamada `DeleteMessage` proporcionando el identificador único `ReceiptHandle` provisto con el mensaje procesado.
   - **Manejo de Errores:** Si el procesamiento del mensaje en el backend falla (por caída de base de datos o error interno), la llamada `DeleteMessage` **no debe ser ejecutada**. Esto asegura que el mensaje, al expirar su *Visibility Timeout*, vuelva a estar visible en la cola para ser consumido nuevamente por otra instancia del servidor backend, garantizando que ninguna alerta crítica se pierda por fallas transitorias de infraestructura.
3. **Distribución en Tiempo Real a la Interfaz de Usuario:**
   - El hilo del backend que procesa el mensaje utiliza un bus de eventos local (o una arquitectura basada en Redis Pub/Sub para múltiples instancias) para transferir los datos al servidor de WebSockets.
   - El servidor de WebSockets despacha de inmediato el evento formateado en JSON al Dashboard web de los usuarios en pantalla activa sin necesidad de refrescar la aplicación cliente.
