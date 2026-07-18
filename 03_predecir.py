# ============================================================
# 03_predecir.py (Supervisado)
# Predice anomalias en nuevos logs usando Random Forest
# con clasificacion hibrida (reglas + RF).
# Mantiene historial temporal entre predicciones para
# calculo correcto de Delta_Time y ventanas de frecuencia.
# ============================================================

import os
import json
import joblib
import re
import numpy as np
import pandas as pd
from collections import deque

from utils import LOG_PATTERN, MONTH_MAP, parse_log_message, COLUMNAS_MODELO

pd.set_option('display.max_colwidth', 220)

print("\n[INFO IMPORTS C3]")
print("Librerias cargadas correctamente.")
print("pandas:", pd.__version__)
print("NumPy:", np.__version__)

# ============================================================
# CONFIGURACION DE RUTAS
# ============================================================

CARPETA_MODELOS = os.path.join(os.path.dirname(__file__), 'models')
CARPETA_TRABAJO = os.path.join(os.path.dirname(__file__), 'output')

print('Carpeta de modelos:', CARPETA_MODELOS)

# ============================================================
# CARGA DEL MODELO Y CONFIGURACION
# ============================================================

RUTA_MODELO = os.path.join(CARPETA_MODELOS, 'logguardian_random_forest.pkl')
RUTA_METADATA = os.path.join(CARPETA_MODELOS, 'logguardian_random_forest_metadata.json')

if not os.path.exists(RUTA_MODELO):
    raise FileNotFoundError(
        'No se encontro logguardian_random_forest.pkl. '
        'Ejecuta primero 02_entrenar_modelo.py'
    )

modelo = joblib.load(RUTA_MODELO)
print('Modelo cargado:', RUTA_MODELO)

# Cargar umbral optimo desde metadatos (si existe)
UMBRAL = 0.5
if os.path.exists(RUTA_METADATA):
    with open(RUTA_METADATA, 'r', encoding='utf-8') as f:
        meta = json.load(f)
    if 'umbral_optimo' in meta:
        UMBRAL = meta['umbral_optimo']
        print(f"Umbral optimo cargado desde metadatos: {UMBRAL:.3f}")
else:
    print(f"Usando umbral por defecto: {UMBRAL}")


# ============================================================
# HISTORIAL TEMPORAL PARA PREDICCION EN STREAMING
# Mantiene estado entre llamadas: ultimo timestamp, ventana
# de 60s para frecuencias de mensajes y procesos.
# ============================================================

class HistorialTemporalLogs:
    """Mantiene el contexto temporal entre predicciones sucesivas.
    Permite calcular Delta_Time y frecuencias en ventana deslizante
    de 60 segundos para logs que llegan en streaming."""

    def __init__(self, anio_base=2023):
        """Inicializa el historial. anio_base se usa como referencia
        inicial; se incrementa automaticamente al detectar Dec->Jan."""
        self.anio_actual = anio_base
        self.ultimo_mes = None
        self.ultimo_timestamp = None
        self.mensajes_recientes = deque()
        self.procesos_recientes = deque()

    def reiniciar(self):
        """Reinicia todo el historial para una nueva sesion de logs."""
        self.anio_actual = 2023
        self.ultimo_mes = None
        self.ultimo_timestamp = None
        self.mensajes_recientes.clear()
        self.procesos_recientes.clear()

    def construir_timestamp(self, month, day, time):
        """Reconstruye un timestamp completo a partir de mes, dia y hora.
        Detecta cambios de ano (Dec -> Jan) incrementando anio_actual."""
        mes_num = MONTH_MAP.get(str(month))
        if mes_num is None:
            return pd.NaT
        if self.ultimo_mes is not None and mes_num < self.ultimo_mes:
            self.anio_actual += 1

        timestamp = pd.to_datetime(
            f'{self.anio_actual} {month} {day} {time}',
            format='%Y %b %d %H:%M:%S', errors='coerce'
        )
        if not pd.isna(timestamp):
            self.ultimo_mes = mes_num
        return timestamp

    def calcular_delta_y_actualizar(self, timestamp):
        """Calcula Delta_Time (segundos) desde el ultimo evento
        y actualiza el historial. Si no hay evento previo o el
        timestamp es invalido, retorna NaN y has_previous=0."""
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
        """Cuenta cuantas veces aparecio el mismo mensaje en los
        ultimos 60 segundos usando una cola deslizante (deque)."""
        if pd.isna(timestamp):
            return np.nan
        limite = timestamp - pd.Timedelta(seconds=60)
        while self.mensajes_recientes and self.mensajes_recientes[0][0] < limite:
            self.mensajes_recientes.popleft()
        conteo = sum(1 for ts, msg in self.mensajes_recientes if msg == contenido)
        self.mensajes_recientes.append((timestamp, contenido))
        return conteo

    def contar_proceso_reciente(self, proceso, timestamp):
        """Cuenta cuantas veces aparecio el mismo proceso en los
        ultimos 60 segundos usando una cola deslizante (deque)."""
        if pd.isna(timestamp):
            return np.nan
        limite = timestamp - pd.Timedelta(seconds=60)
        while self.procesos_recientes and self.procesos_recientes[0][0] < limite:
            self.procesos_recientes.popleft()
        conteo = sum(1 for ts, proc in self.procesos_recientes if proc == proceso)
        self.procesos_recientes.append((timestamp, proceso))
        return conteo


# Historial global persistente durante la sesion
historial_global = HistorialTemporalLogs()
print('Historial temporal inicializado (ano base 2023, sin evento anterior).')


# ============================================================
# PREPARACION DE LOGS EN STREAMING
# Parsea cada log, construye timestamp, calcula Delta_Time,
# codificacion ciclica, metadatos del mensaje y frecuencias
# en ventana de 60s usando el historial temporal.
# ============================================================

def preparar_nuevos_logs(logs, historial=None):
    """Convierte una lista de lineas de log en un DataFrame con
    todas las features que espera el modelo, manteniendo el
    historial temporal entre llamadas."""
    if historial is None:
        historial = historial_global

    registros = []
    for log in logs:
        datos = parse_log_message(log)

        timestamp = historial.construir_timestamp(
            datos['Month'], datos['Day'], datos['Time']
        )

        delta_time, has_previous = historial.calcular_delta_y_actualizar(timestamp)

        if pd.isna(timestamp):
            hour_decimal = np.nan
            day_of_week = np.nan
        else:
            hour_decimal = (
                timestamp.hour + timestamp.minute / 60 + timestamp.second / 3600
            )
            day_of_week = timestamp.dayofweek

        time_sin = (
            np.sin(2 * np.pi * hour_decimal / 24)
            if not pd.isna(hour_decimal) else np.nan
        )
        time_cos = (
            np.cos(2 * np.pi * hour_decimal / 24)
            if not pd.isna(hour_decimal) else np.nan
        )
        day_sin = (
            np.sin(2 * np.pi * day_of_week / 7)
            if not pd.isna(day_of_week) else np.nan
        )
        day_cos = (
            np.cos(2 * np.pi * day_of_week / 7)
            if not pd.isna(day_of_week) else np.nan
        )

        contenido = str(datos['MessageContent'])
        msg_length = len(contenido)
        digit_count = sum(c.isdigit() for c in contenido)
        digit_ratio_calc = digit_count / msg_length if msg_length > 0 else 0.0
        msg_freq_60s_calc = historial.contar_mensaje_reciente(contenido, timestamp)
        msg_has_ip_calc = 1 if re.search(r'\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b', contenido) else 0
        uppercase_count = sum(c.isupper() for c in contenido)
        uppercase_ratio_calc = uppercase_count / msg_length if msg_length > 0 else 0.0
        process_freq_60s_calc = historial.contar_proceso_reciente(datos['Process'], timestamp)

        registros.append({
            'raw_message': log,
            'Timestamp': timestamp,
            'Host': datos['Host'],
            'Process': datos['Process'],
            'PID': pd.to_numeric(datos['PID'], errors='coerce'),
            'MessageContent': contenido,
            'Delta_Time': delta_time,
            'Has_Previous_Event': has_previous,
            'Time_sin': time_sin, 'Time_cos': time_cos,
            'Day_sin': day_sin, 'Day_cos': day_cos,
            'msg_length': msg_length,
            'digit_ratio': digit_ratio_calc,
            'msg_freq_60s': msg_freq_60s_calc,
            'msg_has_ip': msg_has_ip_calc,
            'uppercase_ratio': uppercase_ratio_calc,
            'process_freq_60s': process_freq_60s_calc
        })

    return pd.DataFrame(registros)

print("[INFO] Funcion preparar_nuevos_logs disponible.")


# ============================================================
# PREDICCION: probabilidad + clasificacion con umbral
# ============================================================

def predecir_logs(logs, historial=None, umbral=None):
    """Predice si una lista de logs es normal o anomalo.
    Retorna DataFrame con Timestamp, Process, MessageContent,
    Prob_Anomalia y RF_Class."""
    if historial is None:
        historial = historial_global
    if umbral is None:
        umbral = UMBRAL

    df_nuevos = preparar_nuevos_logs(logs, historial=historial)
    X_nuevo = df_nuevos[COLUMNAS_MODELO]

    prob_anomalia = modelo.predict_proba(X_nuevo)[:, 1]
    pred_clase = (prob_anomalia >= umbral).astype(int)

    df_nuevos['RF_Class'] = np.where(pred_clase == 1, 'Anómalo', 'Normal')
    df_nuevos['Prob_Anomalia'] = prob_anomalia

    columnas_salida = [
        'Timestamp', 'Process', 'MessageContent',
        'Delta_Time', 'Has_Previous_Event',
        'Prob_Anomalia', 'RF_Class'
    ]
    return df_nuevos[columnas_salida]

print("[INFO] Funcion predecir_logs disponible.")


# ============================================================
# DEMO: ejecutar directamente para probar con logs de ejemplo
# ============================================================

if __name__ == '__main__':
    historial_demo = HistorialTemporalLogs()

    logs_demo = [
        'Jun 14 15:16:01 combo sshd[19939]: authentication failure for user root',
        'Jun 14 15:16:02 combo sshd[19940]: authentication failure for user root',
        'Jun 14 15:16:02 combo sshd[19941]: authentication failure for user root',
        'Jun 14 15:20:00 combo su[20001]: session opened for user cyrus by uid=0',
        'Jun 14 15:25:30 combo logrotate: ALERT exited abnormally with [1]'
    ]

    resultado_demo = predecir_logs(
        logs_demo,
        historial=historial_demo
    )

    print(resultado_demo)

    print("\n[INFO DEMO C3]")
    print("Número de logs analizados:", len(resultado_demo))

    print("\nDistribución:")
    print(
        resultado_demo['RF_Class']
        .value_counts()
        .rename_axis('RF_Class')
        .reset_index(name='Cantidad')
    )

    print("\nValores de Delta_Time obtenidos:")
    print(
        resultado_demo[
            [
                'Timestamp',
                'Delta_Time',
                'Has_Previous_Event'
            ]
        ]
    )

    print("\nResumen de Prob_Anomalia:")
    print(
        resultado_demo['Prob_Anomalia']
        .describe()
        .to_frame(name='Prob_Anomalia')
    )

    historial_web = HistorialTemporalLogs()

    # Primera solicitud
    log_1 = [
        'Jun 22 03:18:20 combo sshd[16248]: authentication failure; user=root'
    ]

    resultado_1 = predecir_logs(
        log_1,
        historial=historial_web
    )

    print('PRIMER LOG:')
    print(resultado_1)

    # Segunda solicitud
    log_2 = [
        'Jun 22 03:18:23 combo sshd[16249]: authentication failure; user=root'
    ]

    resultado_2 = predecir_logs(
        log_2,
        historial=historial_web
    )

    print('SEGUNDO LOG:')
    print(resultado_2)

    print("\n[INFO HISTORIAL WEB C3]")
    print("Después del primer log:")
    print("Delta_Time:", resultado_1['Delta_Time'].iloc[0])
    print("Has_Previous_Event:", resultado_1['Has_Previous_Event'].iloc[0])

    print("\nDespués del segundo log:")
    print("Delta_Time:", resultado_2['Delta_Time'].iloc[0])
    print("Has_Previous_Event:", resultado_2['Has_Previous_Event'].iloc[0])

    print("\nÚltimo Timestamp guardado en historial_web:")
    print(historial_web.ultimo_timestamp)

    historial_global.reiniciar()

    print('Historial global reiniciado correctamente.')

    print("\n[INFO RESET C3]")
    print("Último mes después del reinicio:", historial_global.ultimo_mes)
    print("Último Timestamp después del reinicio:", historial_global.ultimo_timestamp)
    print("El próximo log será tratado como primer evento sin historial previo.")
