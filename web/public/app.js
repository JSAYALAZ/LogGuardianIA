// ==========================================================================
// LOGICA DE CLIENTE: LOGGUARDIAN SOC DASHBOARD
// ==========================================================================

// Variables de Estado Local
let alerts = [];
let totalAlertCount = 0;
let failureCount = 0;
let anomalyCount = 0;
let latencies = [];
let chart = null;

// Inicialización de Gráficos (Chart.js)
function initChart() {
  const ctx = document.getElementById("anomalyChart").getContext("2d");
  
  // Generar etiquetas de los últimos 10 minutos
  const labels = Array.from({ length: 10 }, (_, i) => {
    const d = new Date();
    d.setMinutes(d.getMinutes() - (9 - i));
    return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  });

  chart = new Chart(ctx, {
    type: 'line',
    data: {
      labels: labels,
      datasets: [
        {
          label: 'Fallas Críticas',
          data: Array(10).fill(0),
          borderColor: 'rgb(255, 0, 64)',
          backgroundColor: 'rgba(255, 0, 64, 0.1)',
          borderWidth: 2,
          tension: 0.3,
          fill: true
        },
        {
          label: 'Eventos Anómalos',
          data: Array(10).fill(0),
          borderColor: 'rgb(255, 149, 0)',
          backgroundColor: 'rgba(255, 149, 0, 0.1)',
          borderWidth: 2,
          tension: 0.3,
          fill: true
        }
      ]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: {
          labels: {
            color: '#94a3b8',
            font: { family: 'Rajdhani', size: 12, weight: 'bold' }
          }
        }
      },
      scales: {
        x: {
          grid: { color: 'rgba(255, 255, 255, 0.03)' },
          ticks: { color: '#94a3b8', font: { family: 'Share Tech Mono' } }
        },
        y: {
          grid: { color: 'rgba(255, 255, 255, 0.03)' },
          ticks: { color: '#94a3b8', font: { family: 'Share Tech Mono' }, stepSize: 1 },
          min: 0
        }
      }
    }
  });

  // Intervalo para actualizar etiquetas de tiempo del gráfico y rotar datos históricos cada 60s
  setInterval(() => {
    const nowStr = new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    chart.data.labels.shift();
    chart.data.labels.push(nowStr);
    
    // Desplazar datasets para simular evolución temporal activa
    chart.data.datasets[0].data.shift();
    chart.data.datasets[0].data.push(0);
    chart.data.datasets[1].data.shift();
    chart.data.datasets[1].data.push(0);
    
    chart.update('none');
  }, 60000);
}

// Agregar punto de datos al gráfico en el intervalo de tiempo actual (último índice)
function addDataPointToChart(classification) {
  if (!chart) return;
  const lastIndex = chart.data.datasets[0].data.length - 1;
  if (classification === 'Falla') {
    chart.data.datasets[0].data[lastIndex]++;
  } else if (classification === 'Anómalo') {
    chart.data.datasets[1].data[lastIndex]++;
  }
  chart.update();
}

// Sistema de Consola de Auditoría
function writeToConsole(message, type = "system-msg") {
  const consoleEl = document.getElementById("console-stream");
  const time = new Date().toLocaleTimeString();
  
  const line = document.createElement("div");
  line.className = `console-line ${type}`;
  line.textContent = `[${time}] ${message}`;
  
  consoleEl.appendChild(line);
  consoleEl.scrollTop = consoleEl.scrollHeight;

  // Limitar líneas de consola para evitar lag
  while (consoleEl.children.length > 80) {
    consoleEl.removeChild(consoleEl.firstChild);
  }
}

// Limpiar consola
document.getElementById("clear-console-btn").addEventListener("click", () => {
  const consoleEl = document.getElementById("console-stream");
  consoleEl.innerHTML = "";
  writeToConsole("Consola de auditoría reiniciada por operador.", "system-msg");
});

// Actualizar Métricas en Pantalla
function updateMetrics(alert) {
  totalAlertCount++;
  document.getElementById("val-total").textContent = totalAlertCount;
  document.getElementById("alerts-count").textContent = `${totalAlertCount} Alertas`;

  const details = alert.detalles_ia || {};
  
  // Contar por tipo
  if (alert.alerta.includes("[Falla]") || details.rule_class === "Falla") {
    failureCount++;
    document.getElementById("val-failures").textContent = failureCount;
  } else {
    anomalyCount++;
    document.getElementById("val-anomalies").textContent = anomalyCount;
  }

  // Calcular latencia del pipeline (Tiempo desde detección del borde hasta recepción)
  if (alert.timestamp_deteccion) {
    const rxTime = Date.now() / 1000;
    const latency = Math.max(0, rxTime - alert.timestamp_deteccion);
    latencies.push(latency);
    
    // Mantener últimas 20 latencias
    if (latencies.length > 20) latencies.shift();
    
    const avgLatency = latencies.reduce((a, b) => a + b, 0) / latencies.length;
    document.getElementById("val-latency").textContent = `${avgLatency.toFixed(2)}s`;
  }
}

// Renderizar Alerta en la Lista
function renderAlert(alert) {
  const alertsList = document.getElementById("alerts-list");
  const noAlertsMsg = document.getElementById("no-alerts-msg");

  if (noAlertsMsg) {
    noAlertsMsg.style.display = "none";
  }

  const details = alert.detalles_ia || {};
  const isFailure = alert.alerta.includes("[Falla]") || details.rule_class === "Falla";
  const typeClass = isFailure ? "failure" : "anomalous";
  const iconClass = isFailure ? "fa-solid fa-triangle-exclamation" : "fa-solid fa-user-shield";
  const score = details.anomaly_score !== undefined ? details.anomaly_score.toFixed(4) : "N/A";
  
  // Formatear Timestamp de detección
  let formattedTime = "N/A";
  if (alert.timestamp_deteccion) {
    formattedTime = new Date(alert.timestamp_deteccion * 1000).toLocaleString();
  }

  // Construir elemento HTML
  const item = document.createElement("div");
  item.className = `alert-item ${typeClass}`;
  item.id = `alert-${alert.timestamp_deteccion || Date.now()}`;
  item.innerHTML = `
    <div class="alert-status-icon">
      <i class="${iconClass}"></i>
    </div>
    <div class="alert-content-summary">
      <div class="alert-title">${alert.alerta}</div>
      <div class="alert-meta">
        <span><i class="fa-solid fa-server"></i> ${alert.nodo_borde || "Borde"}</span>
        <span><i class="fa-regular fa-clock"></i> ${formattedTime}</span>
      </div>
    </div>
    <div class="alert-score-badge">
      <span class="score">${score}</span>
      <span class="label">SCORE</span>
    </div>
  `;

  // Al hacer clic abre detalle
  item.addEventListener("click", () => openDetailModal(alert));

  // Insertar al inicio de la lista
  alertsList.insertBefore(item, alertsList.firstChild);

  // Limitar número de alertas mostradas en el DOM para rendimiento
  while (alertsList.children.length > 50) {
    alertsList.removeChild(alertsList.lastChild);
  }
}

// Modal de Inspección Profunda
function openDetailModal(alert) {
  const modal = document.getElementById("alert-modal");
  const details = alert.detalles_ia || {};
  const isFailure = alert.alerta.includes("[Falla]") || details.rule_class === "Falla";
  
  const classText = isFailure ? "FALLA CRÍTICA" : "AMENAZA ANÓMALA";
  const classBadge = document.getElementById("modal-class-badge");
  classBadge.textContent = classText;
  classBadge.className = `badge-status ${isFailure ? 'falla' : 'anomalo'}`;

  // Score
  const scoreVal = details.anomaly_score !== undefined ? details.anomaly_score.toFixed(6) : "0.0";
  document.getElementById("modal-score-val").textContent = scoreVal;
  
  // Llenar barra de progreso (score normalizado heurísticamente para visualización 0 a 1)
  const scoreBar = document.getElementById("modal-score-bar");
  let percent = 0;
  if (details.anomaly_score !== undefined) {
    // Si el score viene de IForest (negativos son anomalías), o normalizado
    // Ajustar porcentaje para que sea visualmente impactante
    percent = Math.min(100, Math.max(10, Math.abs(details.anomaly_score) * 100));
  }
  scoreBar.style.width = `${percent}%`;
  scoreBar.className = `progress-bar-fill ${isFailure ? 'falla-bar' : 'anomalo-bar'}`;

  // Otros campos
  document.getElementById("modal-edge-node").textContent = alert.nodo_borde || "RaspberryPi-Edge-01";
  document.getElementById("modal-time").textContent = alert.timestamp_deteccion ? new Date(alert.timestamp_deteccion * 1000).toLocaleString() : "N/A";
  document.getElementById("modal-rule").textContent = details.rule_class || "N/A";
  document.getElementById("modal-delta").textContent = details.delta_time ? `${details.delta_time.toFixed(4)}s` : "N/A";
  
  // Log crudo
  document.getElementById("modal-raw-log").textContent = alert.log_crudo || "No proporcionado";

  // Formatear JSON completo
  document.getElementById("modal-json-payload").textContent = JSON.stringify(alert, null, 2);

  modal.classList.add("open");
}

// Cerrar Modal
document.getElementById("close-modal-btn").addEventListener("click", () => {
  document.getElementById("alert-modal").classList.remove("open");
});

// Cerrar modal al hacer clic fuera del contenedor
window.addEventListener("click", (e) => {
  const modal = document.getElementById("alert-modal");
  if (e.target === modal) {
    modal.classList.remove("open");
  }
});

// Sistema de Conexión en Tiempo Real (SSE)
let sseSource = null;
let reconnectDelay = 2000;

function connectSSE() {
  if (sseSource) {
    sseSource.close();
  }

  writeToConsole("Estableciendo enlace de datos SSE con servidor local...", "system-msg");
  sseSource = new EventSource("/api/events");

  sseSource.onopen = () => {
    writeToConsole("Conexión con el servidor backend establecida con éxito.", "normal");
    reconnectDelay = 2000; // Resetear retraso de reintento
  };

  sseSource.onerror = (err) => {
    writeToConsole(`Enlace perdido. Reintentando en ${(reconnectDelay / 1000).toFixed(0)} segundos...`, "failure");
    updateConnectionStatus("DISCONNECTED", "Fallo de conexión SSE");
    
    setTimeout(() => {
      reconnectDelay = Math.min(30000, reconnectDelay * 2); // Exponential backoff
      connectSSE();
    }, reconnectDelay);
  };

  sseSource.onmessage = (event) => {
    try {
      const payload = JSON.parse(event.data);
      
      if (payload.type === "status") {
        updateConnectionStatus(payload.status, payload.error);
      } else if (payload.type === "keep-alive") {
        updateConnectionStatus(payload.status);
      } else if (payload.type === "alert") {
        const alert = payload.data;
        
        // Procesar alerta
        updateMetrics(alert);
        renderAlert(alert);
        
        // Registrar en consola
        const details = alert.detalles_ia || {};
        const isFailure = alert.alerta.includes("[Falla]") || details.rule_class === "Falla";
        const logMsg = `ALERTA [${isFailure ? 'FALLA' : 'ANÓMALO'}] score=${details.anomaly_score?.toFixed(4)}: ${alert.log_crudo}`;
        writeToConsole(logMsg, isFailure ? "failure" : "anomalous");
        
        // Actualizar Gráfico
        addDataPointToChart(isFailure ? 'Falla' : 'Anómalo');
      }
    } catch (e) {
      console.error("Error al procesar mensaje SSE:", e);
    }
  };
}

// Actualizar barra de estado en el Dashboard
function updateConnectionStatus(status, errorMsg = "") {
  const indicator = document.getElementById("status-indicator");
  const statusText = document.getElementById("status-text");
  const urlText = document.getElementById("sqs-url-text");

  indicator.className = "status-indicator";

  if (status === "RUNNING") {
    indicator.classList.add("online");
    statusText.textContent = "ONLINE | MONITOREANDO SQS";
    statusText.className = "text-green";
    urlText.textContent = "Bucle de Long Polling activo en AWS";
  } else if (status === "MISSING_CREDENTIALS") {
    indicator.classList.add("missing");
    statusText.textContent = "FALTAN CREDENCIALES AWS";
    statusText.className = "text-orange";
    urlText.textContent = "Configure el archivo .env del backend";
  } else if (status === "ERROR") {
    indicator.classList.add("error");
    statusText.textContent = "ERROR DE CONEXIÓN AWS";
    statusText.className = "text-red";
    urlText.textContent = errorMsg || "Error en el SDK de AWS";
  } else {
    indicator.classList.add("offline");
    statusText.textContent = "DESCONECTADO";
    statusText.className = "";
    urlText.textContent = errorMsg || "Servidor backend inaccesible";
  }
}

// Configuración inicial del Backend al cargar
async function fetchConfig() {
  try {
    const res = await fetch("/api/config");
    const config = await res.json();
    if (config.queueUrl) {
      document.getElementById("sqs-url-text").textContent = `Cola: ${config.queueUrl}`;
    }
  } catch (e) {
    console.error("No se pudo obtener la configuración del backend:", e);
  }
}

// Carga Inicial
window.addEventListener("DOMContentLoaded", () => {
  initChart();
  fetchConfig();
  connectSSE();
});
