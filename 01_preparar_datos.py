# ============================================================
# 01_preparar_datos.py — Descarga, parseo y extraccion de
#                        features del Linux Log Dataset.
# Proposito: Obtener logs de Zenodo, parsearlos con regex,
#            construir features temporales y textuales, y
#            guardar el dataset procesado.
# Salida: output/linux_logs_procesados.csv
# ============================================================

import numpy as np
import pandas as pd
import os
import re
import urllib.request
import tarfile

from utils import LOG_PATTERN, parse_log_message, clasificar_log_por_reglas

# ============================================================
# CONFIGURACION DE RUTAS
# ============================================================

CARPETA_TRABAJO = os.path.join(os.path.dirname(__file__), 'output')
os.makedirs(CARPETA_TRABAJO, exist_ok=True)

RUTA_LOG = os.path.join(os.path.dirname(__file__), 'data', 'Linux.log')
os.makedirs(os.path.dirname(RUTA_LOG), exist_ok=True)

# ============================================================
# DESCARGA DEL DATASET DESDE ZENODO
# ============================================================

if not os.path.exists(RUTA_LOG):
    url = "https://zenodo.org/records/1596245/files/Linux.tar.gz?download=1"
    tar_path = os.path.join(os.path.dirname(RUTA_LOG), 'Linux.tar.gz')
    urllib.request.urlretrieve(url, tar_path)
    with tarfile.open(tar_path, 'r:gz') as tar:
        tar.extractall(path=os.path.dirname(RUTA_LOG))
    os.remove(tar_path)

with open(RUTA_LOG, 'r', encoding='latin-1') as f:
    lines = f.readlines()

df_logs = pd.DataFrame([line.strip() for line in lines], columns=["raw_message"])
print('Total de lineas cargadas:', len(df_logs))

# ============================================================
# PARSEO DE LINEAS CON REGEX
# ============================================================

df_parsed = df_logs['raw_message'].apply(parse_log_message)
df_parsed = pd.json_normalize(df_parsed)
df_parsed['Process'] = df_parsed['Process'].str.strip()
df_parsed['PID'] = pd.to_numeric(df_parsed['PID'], errors='coerce')

df = pd.concat(
    [df_logs.reset_index(drop=True), df_parsed.reset_index(drop=True)],
    axis=1
)

# ============================================================
# CONSTRUCCION DEL TIMESTAMP
# El dataset original no incluye el año. Se asume 2023 como
# base y se detecta cambio de año cuando el mes disminuye.
# ============================================================

df['OriginalOrder'] = np.arange(len(df))

month_map = {
    'Jan': 1, 'Feb': 2, 'Mar': 3, 'Apr': 4,
    'May': 5, 'Jun': 6, 'Jul': 7, 'Aug': 8,
    'Sep': 9, 'Oct': 10, 'Nov': 11, 'Dec': 12
}

df['Month_num_aux'] = df['Month'].map(month_map)
year_rollover = df['Month_num_aux'].diff().lt(0).fillna(False).cumsum()
df['Aux_Year'] = 2023 + year_rollover

df['Timestamp'] = pd.to_datetime(
    df['Aux_Year'].astype('Int64').astype(str) + ' ' +
    df['Month'].astype(str) + ' ' +
    df['Day'].astype(str) + ' ' +
    df['Time'].astype(str),
    format='%Y %b %d %H:%M:%S',
    errors='coerce'
)

df['Date'] = df['Timestamp'].dt.date

# ============================================================
# FEATURES TEMPORALES
# Delta_Time: segundos desde el evento anterior.
# Time_sin/cos: codificacion ciclica de la hora (periodo 24h).
# Day_sin/cos: codificacion ciclica del dia de semana.
# ============================================================

df = df.sort_values(['Timestamp', 'OriginalOrder'], na_position='last').reset_index(drop=True)

df['Delta_Time'] = df['Timestamp'].diff().dt.total_seconds().clip(lower=0)
df['Has_Previous_Event'] = df['Delta_Time'].notna().astype(int)
df['Hour_Decimal'] = (
    df['Timestamp'].dt.hour +
    df['Timestamp'].dt.minute / 60 +
    df['Timestamp'].dt.second / 3600
)
df['Time_sin'] = np.sin(2 * np.pi * df['Hour_Decimal'] / 24)
df['Time_cos'] = np.cos(2 * np.pi * df['Hour_Decimal'] / 24)
df['Day_of_week'] = df['Timestamp'].dt.dayofweek
df['Day_sin'] = np.sin(2 * np.pi * df['Day_of_week'] / 7)
df['Day_cos'] = np.cos(2 * np.pi * df['Day_of_week'] / 7)

# ============================================================
# FEATURES DE METADATOS DEL MENSAJE
# msg_length, digit_ratio, msg_freq_60s, msg_has_ip,
# uppercase_ratio, process_freq_60s
# ============================================================

df['msg_length'] = df['MessageContent'].fillna('').str.len()
df['digit_ratio'] = (
    df['MessageContent'].fillna('')
    .str.replace(r'[^0-9]', '', regex=True)
    .str.len() / df['msg_length'].replace(0, 1)
)

df['msg_freq_60s'] = np.nan
df['process_freq_60s'] = np.nan
mask_valid_ts = df['Timestamp'].notna()

if mask_valid_ts.any():
    # Creamos copia de trabajo con un indice temporal secuencial unico
    df_valid = df[mask_valid_ts].copy()
    df_valid['temp_index'] = np.arange(len(df_valid))
    df_valid_ts = df_valid.set_index('Timestamp')
    
    # 1. msg_freq_60s correctamente alineado
    df_valid_ts['MessageContent'] = df_valid_ts['MessageContent'].fillna('')
    df_sorted_msg = df_valid_ts.sort_values(by=['MessageContent', 'Timestamp'], kind='stable')
    msg_freq = df_valid_ts.groupby('MessageContent')['MessageContent'].rolling('60s').count()
    df_sorted_msg['msg_freq_60s_val'] = msg_freq.values
    df_valid['msg_freq_60s'] = df_sorted_msg.sort_values(by='temp_index')['msg_freq_60s_val'].values
    
    # 2. process_freq_60s correctamente alineado
    df_valid_ts['Process'] = df_valid_ts['Process'].fillna('desconocido')
    df_sorted_proc = df_valid_ts.sort_values(by=['Process', 'Timestamp'], kind='stable')
    proc_freq = df_valid_ts.groupby('Process')['Process'].rolling('60s').count()
    df_sorted_proc['process_freq_60s_val'] = proc_freq.values
    df_valid['process_freq_60s'] = df_sorted_proc.sort_values(by='temp_index')['process_freq_60s_val'].values
    
    # Escribir de vuelta en el DataFrame original
    df.loc[mask_valid_ts, 'msg_freq_60s'] = df_valid['msg_freq_60s'].values
    df.loc[mask_valid_ts, 'process_freq_60s'] = df_valid['process_freq_60s'].values

df['msg_has_ip'] = (
    df['MessageContent'].fillna('')
    .str.contains(r'\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b', regex=True, na=False)
    .astype(int)
)
df['uppercase_ratio'] = (
    df['MessageContent'].fillna('')
    .str.findall(r'[A-Z]').str.len() / df['msg_length'].replace(0, 1)
)

# ============================================================
# CLASIFICACION POR REGLAS HEURISTICAS (ground truth debil)
# ============================================================

df['Rule_Class'] = df['MessageContent'].fillna('').apply(clasificar_log_por_reglas)

print('Distribucion de Rule_Class (clasificacion de referencia):')
print(df['Rule_Class'].value_counts())

# ============================================================
# EXPORTACION
# ============================================================

archivo_salida = os.path.join(CARPETA_TRABAJO, 'linux_logs_procesados.csv')
df.to_csv(archivo_salida, index=False, encoding='utf-8')
print('Dataset procesado guardado:', archivo_salida)
print('Filas:', len(df), '| Columnas:', len(df.columns))
