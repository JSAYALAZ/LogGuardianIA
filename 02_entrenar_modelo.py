# ============================================================
# 02_entrenar_modelo.py (Supervisado)
# Entrena un Random Forest Classifier sobre logs etiquetados.
# Pipeline completo: TF-IDF + OHE + escalado + RF.
# Incluye validacion K-Fold, busqueda de hiperparametros,
# optimizacion de umbral, y guardado del modelo final.
# ============================================================

import os
import json
import joblib
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (precision_score, recall_score, f1_score,
                             accuracy_score, confusion_matrix,
                             roc_auc_score, roc_curve)
from sklearn.model_selection import train_test_split

from utils import VAR_NUMERICAS, COLUMNAS_MODELO

pd.set_option('display.max_colwidth', 220)

# ============================================================
# CONFIGURACION DE RUTAS
# ============================================================

CARPETA_TRABAJO = os.path.join(os.path.dirname(__file__), 'output')
CARPETA_MODELOS = os.path.join(os.path.dirname(__file__), 'models')
os.makedirs(CARPETA_TRABAJO, exist_ok=True)
os.makedirs(CARPETA_MODELOS, exist_ok=True)

RUTA_CSV = os.path.join(CARPETA_TRABAJO, 'linux_logs_etiquetados.csv')

if not os.path.exists(RUTA_CSV):
    raise FileNotFoundError(
        'No se encontró linux_logs_etiquetados.csv. '
        'Generalo ejecutando: python scripts/label_data.py'
    )

# ============================================================
# CARGA Y VALIDACION DEL DATASET
# ============================================================

df = pd.read_csv(RUTA_CSV)

faltantes = [col for col in COLUMNAS_MODELO if col not in df.columns]
if faltantes:
    raise ValueError(f'Faltan columnas: {faltantes}')

if 'y_binary' not in df.columns:
    raise ValueError('El dataset no contiene y_binary. Ejecuta primero 01_preparar_datos.py')

print(f'Dataset: {len(df):,} reg | Normal: {(df["y_binary"]==0).sum():,} | '
      f'Anomalo: {(df["y_binary"]==1).sum():,} | Tasa: {df["y_binary"].mean():.4f}')

# ============================================================
# SPLIT ESTRATIFICADO 60/20/20
# Preserva la proporcion de anomalias en cada subconjunto.
# ============================================================

df_train_val, df_test = train_test_split(
    df, test_size=0.2, random_state=42, stratify=df['y_binary']
)
df_train, df_val = train_test_split(
    df_train_val, test_size=0.25, random_state=42,
    stratify=df_train_val['y_binary']
)

for split_name, split_df in [('Train', df_train), ('Val', df_val), ('Test', df_test)]:
    y = split_df['y_binary'].values
    print(f'{split_name}: {len(split_df):,} reg | Normal={(y==0).sum():,} | '
          f'Anomalo={(y==1).sum():,} ({y.mean():.2%})')

# ============================================================
# PREPARACION DE DATAFRAMES
# ============================================================

def preparar_df(df_in):
    df_out = df_in.copy()
    df_out['MessageContent'] = df_out['MessageContent'].fillna('').astype(str)
    df_out['Process'] = df_out['Process'].fillna('desconocido').astype(str)
    for col in VAR_NUMERICAS:
        df_out[col] = pd.to_numeric(df_out[col], errors='coerce')
    return df_out

df_modelo_train = preparar_df(df_train)
df_modelo_val = preparar_df(df_val)
df_modelo_test = preparar_df(df_test)

X_train = df_modelo_train[COLUMNAS_MODELO]
X_val = df_modelo_val[COLUMNAS_MODELO]
X_test = df_modelo_test[COLUMNAS_MODELO]
y_train = df_modelo_train['y_binary'].values
y_val = df_modelo_val['y_binary'].values
y_test = df_modelo_test['y_binary'].values

# ============================================================
# PIPELINE DE PREPROCESAMIENTO
# TF-IDF sobre MessageContent, OHE sobre Process,
# imputacion+escalado sobre variables numericas.
# ============================================================

pipeline_numerico = Pipeline(steps=[
    ('imputer', SimpleImputer(strategy='median')),
    ('scaler', StandardScaler())
])

preprocesador = ColumnTransformer(
    transformers=[
        ('texto', TfidfVectorizer(lowercase=True, max_features=3000,
                                  min_df=5, ngram_range=(1, 2)), 'MessageContent'),
        ('proceso', OneHotEncoder(handle_unknown='ignore'), ['Process']),
        ('numerico', pipeline_numerico, VAR_NUMERICAS)
    ],
    remainder='drop'
)

# ============================================================
# FUNCIONES DE EVALUACION
# ============================================================

def calcular_metricas(y_true, y_pred, y_prob=None):
    """Calcula accuracy, precision, recall, specificity, F1 y ROC-AUC."""
    tn, fp, fn, tp = confusion_matrix(y_true, y_pred).ravel()
    specificity = tn / (tn + fp) if (tn + fp) > 0 else 0.0
    metrics = {
        'accuracy': accuracy_score(y_true, y_pred),
        'precision': precision_score(y_true, y_pred, zero_division=0),
        'recall': recall_score(y_true, y_pred, zero_division=0),
        'specificity': specificity,
        'f1': f1_score(y_true, y_pred, zero_division=0),
        'tp': int(tp), 'tn': int(tn), 'fp': int(fp), 'fn': int(fn)
    }
    if y_prob is not None:
        try:
            metrics['roc_auc'] = roc_auc_score(y_true, y_prob)
        except ValueError:
            metrics['roc_auc'] = None
    return metrics

def print_metricas(metrics, label=''):
    roc_str = f"  ROC-AUC:     {metrics['roc_auc']:.4f}" if metrics.get('roc_auc') else ''
    print(f"--- {label} ---")
    print(f"  Accuracy:    {metrics['accuracy']:.4f}")
    print(f"  Precision:   {metrics['precision']:.4f}")
    print(f"  Recall:      {metrics['recall']:.4f}")
    print(f"  Specificity: {metrics['specificity']:.4f}")
    print(f"  F1:          {metrics['f1']:.4f}{roc_str}")
    print(f"  Matriz: TN={metrics['tn']} FP={metrics['fp']} FN={metrics['fn']} TP={metrics['tp']}")

# ============================================================
# VALIDACION K-FOLD CRONOLOGICA (5 pliegues)
# Evalua la estabilidad temporal del modelo.
# ============================================================

print('\n' + '='*60)
print('VALIDACION K-FOLD (5 pliegues)')
print('='*60)

kfold_scores = []
n_total = len(df)

for fold in range(5):
    fold_start = int(n_total * fold / 5)
    fold_mid = int(n_total * (fold + 0.8) / 5)
    fold_end = int(n_total * (fold + 1) / 5)

    if fold_mid - fold_start < 100 or fold_end - fold_mid < 50:
        continue

    idx_train_k = df.iloc[fold_start:fold_mid].index
    idx_test_k = df.iloc[fold_mid:fold_end].index

    df_train_k = preparar_df(df.loc[idx_train_k])
    df_test_k = preparar_df(df.loc[idx_test_k])

    X_train_k = df_train_k[COLUMNAS_MODELO]
    X_test_k = df_test_k[COLUMNAS_MODELO]
    y_train_k = df_train_k['y_binary'].values
    y_test_k = df_test_k['y_binary'].values

    pipe_k = Pipeline(steps=[
        ('preprocesador', preprocesador),
        ('rf', RandomForestClassifier(
            n_estimators=200, max_depth=20, class_weight='balanced',
            random_state=42, n_jobs=-1
        ))
    ])
    pipe_k.fit(X_train_k, y_train_k)
    preds_k = pipe_k.predict(X_test_k)
    prob_k = pipe_k.predict_proba(X_test_k)[:, 1]
    met_k = calcular_metricas(y_test_k, preds_k, prob_k)
    kfold_scores.append(met_k)
    print(f'  Fold {fold+1}: F1={met_k["f1"]:.4f} ROC-AUC={met_k["roc_auc"]:.4f} '
          f'FP={met_k["fp"]} FN={met_k["fn"]}')

if kfold_scores:
    avg = {k: np.mean([s[k] for s in kfold_scores])
           for k in ['accuracy','precision','recall','specificity','f1']}
    print(f'\n  Promedio K-Fold: Acc={avg["accuracy"]:.4f} Prec={avg["precision"]:.4f} '
          f'Rec={avg["recall"]:.4f} Spec={avg["specificity"]:.4f} F1={avg["f1"]:.4f}')

# ============================================================
# BUSQUEDA DE HIPERPARAMETROS (grid search manual)
# 5 configuraciones de n_estimators, max_depth, class_weight.
# ============================================================

print('\n--- Busqueda de hiperparametros ---')
candidatos = []

rf_candidates = [
    {'n_estimators': 100, 'max_depth': 10, 'class_weight': 'balanced'},
    {'n_estimators': 200, 'max_depth': 20, 'class_weight': 'balanced'},
    {'n_estimators': 300, 'max_depth': 30, 'class_weight': 'balanced'},
    {'n_estimators': 200, 'max_depth': None, 'class_weight': 'balanced'},
    {'n_estimators': 200, 'max_depth': 20, 'class_weight': None},
]

for params in rf_candidates:
    rf = RandomForestClassifier(
        n_estimators=params['n_estimators'],
        max_depth=params['max_depth'],
        class_weight=params['class_weight'],
        random_state=42, n_jobs=-1
    )
    pipe = Pipeline(steps=[('preprocesador', preprocesador), ('modelo', rf)])
    pipe.fit(X_train, y_train)
    pred_val = pipe.predict(X_val)
    prob_val = pipe.predict_proba(X_val)[:, 1]
    f1 = f1_score(y_val, pred_val, zero_division=0)
    precision = precision_score(y_val, pred_val, zero_division=0)
    recall = recall_score(y_val, pred_val, zero_division=0)

    cw_l = str(params['class_weight']) if params['class_weight'] is not None else 'None'
    md_l = str(params['max_depth']) if params['max_depth'] is not None else 'None'
    etiq = f'n_est={params["n_estimators"]} md={md_l} cw={cw_l}'
    print(f'  {etiq}  F1={f1:.4f}  prec={precision:.4f}  rec={recall:.4f}')

    candidatos.append({'pipeline': pipe, 'f1': f1, 'params': etiq, 'modelo': rf})

mejor = max(candidatos, key=lambda c: c['f1'])
print(f'\nMejor config: {mejor["params"]} (F1 val={mejor["f1"]:.4f})')
best_model = mejor['pipeline']

# ============================================================
# OPTIMIZACION DE UMBRAL DE DECISION
# Busca el cutoff que maximiza F1 en validation set.
# ============================================================

print('\n--- Optimizacion de umbral ---')
prob_val = best_model.predict_proba(X_val)[:, 1]
mejor_umbral = 0.5
mejor_f1_umbral = -1

for umbral in np.arange(0.10, 0.95, 0.025):
    pred = (prob_val >= umbral).astype(int)
    f1_u = f1_score(y_val, pred, zero_division=0)
    if f1_u > mejor_f1_umbral:
        mejor_f1_umbral = f1_u
        mejor_umbral = umbral

print(f'  Umbral optimo: {mejor_umbral:.3f} (F1 val={mejor_f1_umbral:.4f})')
print(f'  Umbral 0.5:    F1 val={mejor["f1"]:.4f}')

# ============================================================
# EVALUACION FINAL EN TEST
# ============================================================

print('\n' + '='*60)
print('EVALUACION FINAL')
print('='*60)

y_prob_train = best_model.predict_proba(X_train)[:, 1]
y_prob_test = best_model.predict_proba(X_test)[:, 1]
y_pred_train = (y_prob_train >= mejor_umbral).astype(int)
y_pred_test = (y_prob_test >= mejor_umbral).astype(int)

metrics_train = calcular_metricas(y_train, y_pred_train, y_prob_train)
metrics_test = calcular_metricas(y_test, y_pred_test, y_prob_test)

print_metricas(metrics_train, 'TRAIN')
print_metricas(metrics_test, 'TEST')

# Diagnostico de sobreajuste/subajuste
diff_f1 = abs(metrics_train['f1'] - metrics_test['f1'])
gap_f1 = metrics_train['f1'] - metrics_test['f1']

if metrics_train['f1'] < 0.3 and metrics_test['f1'] < 0.3:
    diag = 'SUBJUSTE'
elif diff_f1 > 0.2 and gap_f1 > 0.1:
    diag = f'POSIBLE SOBREAJUSTE (diferencia={diff_f1:.4f})'
elif diff_f1 < 0.05:
    diag = f'MODELO ROBUSTO (diferencia={diff_f1:.4f})'
else:
    diag = f'RENDIMIENTO MODERADO (diferencia={diff_f1:.4f})'

print(f'Diagnostico: {diag}')
if metrics_train.get('roc_auc') and metrics_test.get('roc_auc'):
    print(f'ROC-AUC train: {metrics_train["roc_auc"]:.4f} | test: {metrics_test["roc_auc"]:.4f}')

cm = confusion_matrix(y_test, y_pred_test)
print(f'\nMatriz de confusion TEST:')
print(f'{"":20s} Normal predicho  Anomalo predicho')
print(f'{"Normal":20s} {cm[0][0]:>8d}        {cm[0][1]:>8d}')
print(f'{"Anomalo":20s} {cm[1][0]:>8d}        {cm[1][1]:>8d}')

# Falsos positivos y falsos negativos
df_resultados = df_modelo_test.copy()
df_resultados['y_pred'] = y_pred_test
df_resultados['y_prob'] = y_prob_test

fp_mask = (y_test == 0) & (y_pred_test == 1)
fn_mask = (y_test == 1) & (y_pred_test == 0)

if fp_mask.sum() > 0:
    print(f'\nFalsos Positivos ({fp_mask.sum()}):')
    print(df_resultados[fp_mask][['Process', 'MessageContent', 'y_prob']].head(10).to_string())
if fn_mask.sum() > 0:
    print(f'\nFalsos Negativos ({fn_mask.sum()}):')
    print(df_resultados[fn_mask][['Process', 'MessageContent', 'y_prob']].head(10).to_string())

# Histograma de probabilidades
plt.figure(figsize=(10, 5))
plt.hist(y_prob_test[y_test == 0], bins=30, alpha=0.6, label='Normal', color='green')
plt.hist(y_prob_test[y_test == 1], bins=30, alpha=0.6, label='Anomalo', color='red')
plt.axvline(mejor_umbral, color='blue', linestyle='--', label=f'threshold={mejor_umbral}')
plt.xlabel('Probabilidad de anomalia')
plt.ylabel('Cantidad')
plt.title('Distribucion de probabilidades en test')
plt.legend()
plt.grid(alpha=0.3)
plt.show()

# ============================================================
# ENTRENAMIENTO DEL MODELO FINAL (con todos los datos)
# y guardado del pipeline completo (.pkl) mas metadatos (.json).
# ============================================================

print('\n--- Entrenando modelo final ---')
df_modelo_full = preparar_df(df)
X_full = df_modelo_full[COLUMNAS_MODELO]
y_full = df_modelo_full['y_binary'].values

modelo_final = mejor['modelo']
pipeline_final = Pipeline(steps=[
    ('preprocesador', ColumnTransformer(
        transformers=[
            ('texto', TfidfVectorizer(lowercase=True, max_features=3000,
                                      min_df=5, ngram_range=(1, 2)), 'MessageContent'),
            ('proceso', OneHotEncoder(handle_unknown='ignore'), ['Process']),
            ('numerico', Pipeline(steps=[
                ('imputer', SimpleImputer(strategy='median')),
                ('scaler', StandardScaler())
            ]), VAR_NUMERICAS)
        ],
        remainder='drop'
    )),
    ('modelo', modelo_final)
])
pipeline_final.fit(X_full, y_full)
print(f'Entrenado con {len(X_full):,} registros | Umbral: {mejor_umbral:.3f}')

ARCHIVO_MODELO = os.path.join(CARPETA_MODELOS, 'logguardian_random_forest.pkl')
joblib.dump(pipeline_final, ARCHIVO_MODELO)
print('Modelo guardado:', ARCHIVO_MODELO)

# Metadatos del modelo (metricas, configuracion, split)
metadata_modelo = {
    'modelo': f'RandomForestClassifier ({mejor["params"]})',
    'tipo_aprendizaje': 'Supervisado (binario)',
    'clases': ['Normal (0)', 'Anomalo/Falla (1)'],
    'umbral_optimo': round(mejor_umbral, 3),
    'dataset_binario': {
        'total_registros': len(df),
        'normales': int((df['y_binary'] == 0).sum()),
        'anomalos': int((df['y_binary'] == 1).sum()),
        'tasa_anomalia': round(float(df['y_binary'].mean()), 4)
    },
    'split_estratificado': {
        'train': {'total': len(df_train), 'anomalos': int(y_train.sum())},
        'val': {'total': len(df_val), 'anomalos': int(y_val.sum())},
        'test': {'total': len(df_test), 'anomalos': int(y_test.sum())}
    },
    'metricas_train': {
        'accuracy': round(metrics_train['accuracy'], 4),
        'precision': round(metrics_train['precision'], 4),
        'recall': round(metrics_train['recall'], 4),
        'specificity': round(metrics_train['specificity'], 4),
        'f1': round(metrics_train['f1'], 4),
        'roc_auc': round(metrics_train['roc_auc'], 4) if metrics_train.get('roc_auc') else None
    },
    'metricas_test': {
        'accuracy': round(metrics_test['accuracy'], 4),
        'precision': round(metrics_test['precision'], 4),
        'recall': round(metrics_test['recall'], 4),
        'specificity': round(metrics_test['specificity'], 4),
        'f1': round(metrics_test['f1'], 4),
        'roc_auc': round(metrics_test['roc_auc'], 4) if metrics_test.get('roc_auc') else None
    },
    'metricas_kfold': {
        'n_folds': len(kfold_scores),
        'avg_accuracy': round(avg['accuracy'], 4) if kfold_scores else None,
        'avg_precision': round(avg['precision'], 4) if kfold_scores else None,
        'avg_recall': round(avg['recall'], 4) if kfold_scores else None,
        'avg_specificity': round(avg['specificity'], 4) if kfold_scores else None,
        'avg_f1': round(avg['f1'], 4) if kfold_scores else None
    }
}

RUTA_METADATA = os.path.join(CARPETA_MODELOS, 'logguardian_random_forest_metadata.json')
with open(RUTA_METADATA, 'w', encoding='utf-8') as f:
    json.dump(metadata_modelo, f, ensure_ascii=False, indent=2)
print('Metadatos guardados:', RUTA_METADATA)
