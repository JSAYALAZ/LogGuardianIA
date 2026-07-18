require("dotenv").config();
const express = require("express");
const cors = require("cors");
const path = require("path");
const { SQSClient, ReceiveMessageCommand, DeleteMessageCommand } = require("@aws-sdk/client-sqs");

const app = express();
const PORT = process.env.PORT || 3000;

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

// Clientes SSE activos
let clients = [];
let sqsStatus = "DISCONNECTED"; // DISCONNECTED, RUNNING, ERROR, MISSING_CREDENTIALS
let lastErrorMessage = "";

// Inicializar cliente SQS de AWS
let sqsClient = null;
const sqsQueueUrl = process.env.AWS_SQS_QUEUE_URL;

if (!process.env.AWS_ACCESS_KEY_ID || !process.env.AWS_SECRET_ACCESS_KEY || !sqsQueueUrl) {
  sqsStatus = "MISSING_CREDENTIALS";
  console.warn("⚠️ Advertencia: Faltan credenciales de AWS o URL de la cola SQS en el archivo .env");
} else {
  try {
    sqsClient = new SQSClient({
      region: process.env.AWS_REGION || "us-east-1",
      credentials: {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
      },
    });
    sqsStatus = "RUNNING";
    console.log("✅ Cliente de AWS SQS inicializado correctamente.");
  } catch (error) {
    sqsStatus = "ERROR";
    lastErrorMessage = error.message;
    console.error("❌ Error al inicializar el cliente de AWS SQS:", error);
  }
}

// Endpoint de Server-Sent Events (SSE) para enviar alertas en tiempo real al frontend
app.get("/api/events", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders();

  // Enviar estado de conexión inicial
  res.write(`data: ${JSON.stringify({ type: "status", status: sqsStatus, error: lastErrorMessage })}\n\n`);

  clients.push(res);
  console.log(`🔌 Cliente conectado a SSE (Total: ${clients.length})`);

  req.on("close", () => {
    clients = clients.filter((c) => c !== res);
    console.log(`🔌 Cliente desconectado de SSE (Restantes: ${clients.length})`);
  });
});

// Endpoint para verificar la salud del backend y la configuración
app.get("/api/config", (req, res) => {
  res.json({
    sqsStatus,
    queueUrl: sqsQueueUrl ? `${sqsQueueUrl.substring(0, 30)}...` : "No configurada",
    region: process.env.AWS_REGION || "us-east-1",
    hasCredentials: !!(process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY)
  });
});

// Función para retransmitir las alertas a todos los clientes web conectados
function broadcastAlert(alert) {
  const payload = {
    type: "alert",
    data: alert,
    timestamp: new Date().toISOString()
  };
  
  clients.forEach((client) => {
    client.write(`data: ${JSON.stringify(payload)}\n\n`);
  });
}

// Bucle de lectura asíncrona de mensajes de AWS SQS (Long Polling)
async function startSQSPolling() {
  if (!sqsClient || !sqsQueueUrl) {
    console.log("💤 Polling SQS inactivo debido a configuración faltante. Esperando credenciales...");
    // Reintentar inicialización en caso de que cambien credenciales en caliente (o para mantener viva la comprobación)
    setTimeout(checkConfigurationAndPoll, 10000);
    return;
  }

  console.log("🕵️ Iniciando lectura en bucle de AWS SQS (Long Polling de 20s)...");

  while (sqsStatus === "RUNNING") {
    try {
      const receiveParams = {
        QueueUrl: sqsQueueUrl,
        MaxNumberOfMessages: 10,
        WaitTimeSeconds: 20, // Activa Long Polling
        AttributeNames: ["All"],
        MessageAttributeNames: ["All"]
      };

      const response = await sqsClient.send(new ReceiveMessageCommand(receiveParams));

      if (response.Messages && response.Messages.length > 0) {
        console.log(`📨 Recibidos ${response.Messages.length} mensajes desde SQS`);

        for (const message of response.Messages) {
          try {
            let alertData = null;
            const body = JSON.parse(message.Body);

            // Verificar si el mensaje viene envuelto en un sobre de AWS SNS
            if (body.Type === "Notification" && body.Message) {
              // El mensaje es del tópico SNS, lo desempaquetamos
              alertData = JSON.parse(body.Message);
            } else {
              // El mensaje viene directo de SQS
              alertData = body;
            }

            // Transmitir alerta a los clientes conectados en tiempo real
            broadcastAlert(alertData);

            // Eliminar mensaje de la cola SQS una vez procesado y despachado con éxito
            const deleteParams = {
              QueueUrl: sqsQueueUrl,
              ReceiptHandle: message.ReceiptHandle
            };
            await sqsClient.send(new DeleteMessageCommand(deleteParams));
            console.log(`🗑️ Mensaje SQS procesado y eliminado: ${message.MessageId}`);

          } catch (parseError) {
            console.error("❌ Error al deserializar o procesar el cuerpo del mensaje:", parseError);
            // Intentar borrarlo de todos modos si es un mensaje corrupto e ilegible
            try {
              await sqsClient.send(new DeleteMessageCommand({
                QueueUrl: sqsQueueUrl,
                ReceiptHandle: message.ReceiptHandle
              }));
            } catch (e) {
              console.error("No se pudo eliminar mensaje corrupto:", e);
            }
          }
        }
      }
    } catch (pollError) {
      console.error("❌ Error durante el polling de SQS:", pollError.message);
      sqsStatus = "ERROR";
      lastErrorMessage = pollError.message;
      
      // Transmitir cambio de estado por fallo a los clientes
      clients.forEach((client) => {
        client.write(`data: ${JSON.stringify({ type: "status", status: "ERROR", error: pollError.message })}\n\n`);
      });

      // Esperar 10 segundos antes de reintentar para no sobrecargar el CPU ante fallos de conexión
      await new Promise((resolve) => setTimeout(resolve, 10000));
      sqsStatus = "RUNNING"; // Restablecer para intentar el bucle nuevamente
    }
  }
}

// Comprueba si las variables se cargaron y arranca el polling
function checkConfigurationAndPoll() {
  if (process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY && process.env.AWS_SQS_QUEUE_URL) {
    try {
      sqsClient = new SQSClient({
        region: process.env.AWS_REGION || "us-east-1",
        credentials: {
          accessKeyId: process.env.AWS_ACCESS_KEY_ID,
          secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
        },
      });
      sqsStatus = "RUNNING";
      lastErrorMessage = "";
      console.log("✅ Cliente de AWS SQS inicializado en reintento.");
      startSQSPolling();
    } catch (error) {
      sqsStatus = "ERROR";
      lastErrorMessage = error.message;
      console.error("❌ Error al inicializar SQS en reintento:", error);
      setTimeout(checkConfigurationAndPoll, 10000);
    }
  } else {
    setTimeout(checkConfigurationAndPoll, 10000);
  }
}

// Envío periódico de keep-alives a clientes SSE para evitar timeouts en navegadores
setInterval(() => {
  if (clients.length > 0) {
    clients.forEach((client) => {
      client.write(`data: ${JSON.stringify({ type: "keep-alive", status: sqsStatus, timestamp: new Date().toISOString() })}\n\n`);
    });
  }
}, 15000);

// Iniciar servidor web y el worker de polling
app.listen(PORT, () => {
  console.log(`🚀 Servidor Dashboard escuchando en http://localhost:${PORT}`);
  startSQSPolling();
});
