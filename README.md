# SmartManuTech Big Data

Prototipo de monitorización industrial con tecnologías Big Data para la detección de anomalías y apoyo al mantenimiento predictivo.

## Descripción

SmartManuTech Big Data es una aplicación de ejemplo orientada al procesamiento de datos IoT en tiempo real. Simula sensores de varias máquinas industriales, ingiere eventos mediante Apache Kafka, procesa los datos con Python, detecta anomalías, almacena históricos, expone la información mediante una API REST y genera ficheros para su visualización en Power BI.

Además, incorpora una parte predictiva con Spark MLlib para estimar la probabilidad de anomalía a partir de variables operativas como temperatura, vibración, velocidad de producción y consumo energético.

## Objetivos del proyecto

- Simular datos IoT de máquinas industriales.
- Procesar eventos en tiempo real con Apache Kafka.
- Detectar anomalías mediante reglas de negocio.
- Almacenar eventos procesados e históricos.
- Exponer los datos mediante una API REST con FastAPI.
- Visualizar los resultados en Power BI.
- Entrenar un modelo predictivo con Spark MLlib.

## Tecnologías utilizadas

- Python
- Apache Kafka
- Kafka UI
- FastAPI
- MinIO
- Power BI
- Spark MLlib
- Docker Compose

## Estructura del proyecto

```text
smartmanutech-bigdata/
├── api/
│   └── main.py
├── consumer/
│   ├── consumer.py
│   └── export_for_powerbi.py
├── producer/
│   └── producer.py
├── ml/
│   └── train_anomaly_model.py
├── data/
│   ├── processed/
│   │   ├── processed_events.jsonl
│   │   ├── powerbi_events.csv
│   │   └── powerbi_predictions.csv
├── docs/
├── dashboard/
├── requirements.txt
└── docker-compose.yml
```

## Arquitectura general

El flujo principal de la aplicación es el siguiente:

1. Un productor en Python genera eventos IoT simulados.
2. Los eventos se envían a Apache Kafka.
3. Un consumidor en Python procesa los mensajes.
4. El consumidor detecta anomalías y enriquece los eventos.
5. Los datos procesados se guardan en JSONL.
6. Los históricos se almacenan en MinIO.
7. FastAPI expone los eventos y estadísticas.
8. Los datos se exportan a CSV para Power BI.
9. Spark MLlib entrena un modelo predictivo.
10. Las predicciones se exportan a CSV para su análisis visual.

## Datos manejados

Cada evento generado por el sistema incluye, entre otros, los siguientes campos:

- `machine_id`
- `timestamp`
- `temperature`
- `vibration`
- `production_speed`
- `energy_consumption`
- `error_code`

Tras el procesamiento, se añaden también:

- `processed_at`
- `anomaly`
- `anomaly_reasons`

En la salida predictiva aparecen además:

- `label`
- `predicted_anomaly`
- `predicted_probability`

## Reglas de detección de anomalías

El sistema considera anómalo un evento si se cumple una o varias de estas condiciones:

- Temperatura mayor que 85
- Vibración mayor que 6
- Velocidad de producción menor que 50
- Consumo energético mayor que 110
- Existencia de `error_code`

Estas reglas permiten simular situaciones de riesgo o mal funcionamiento en la maquinaria.

## Requisitos previos

Antes de ejecutar el proyecto, asegúrate de tener instalado:

- Python 3
- Docker Desktop
- Power BI Desktop
- Java 21
- Entorno virtual de Python recomendado

## Instalación

### 1. Clonar el repositorio

```bash
git clone <URL_DEL_REPOSITORIO>
cd smartmanutech-bigdata
```

### 2. Crear y activar entorno virtual

#### Windows PowerShell

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Instalar dependencias

```bash
pip install -r requirements.txt
```

## Puesta en marcha

### 1. Levantar la infraestructura Docker

```bash
docker compose up -d
```

### 2. Comprobar contenedores

```bash
docker ps
```

## Servicios disponibles

### Kafka UI
`http://localhost:8080`

Permite inspeccionar el topic y visualizar los mensajes.

### MinIO Console
`http://localhost:9001`

Credenciales:
- usuario: `admin`
- contraseña: `password123`

### MinIO API
`http://localhost:9000`

### FastAPI
`http://localhost:8000`

### Swagger FastAPI
`http://localhost:8000/docs`

## Ejecución de la aplicación

### 1. Ejecutar el productor

```bash
python .\producer\producer.py
```

Este proceso genera eventos simulados y los publica en Kafka.

### 2. Ejecutar el consumidor

```bash
python .\consumer\consumer.py
```

Este proceso consume los eventos desde Kafka, detecta anomalías, guarda eventos procesados y sube históricos a MinIO.

### 3. Ejecutar la API

```bash
uvicorn api.main:app --reload
```

La documentación interactiva quedará disponible en:

`http://localhost:8000/docs`

### 4. Exportar datos para Power BI

```bash
python .\consumer\export_for_powerbi.py
```

Este comando genera el archivo:

```text
data/processed/powerbi_events.csv
```

### 5. Entrenar el modelo predictivo

```bash
python .\ml\train_anomaly_model.py
```

Este proceso genera:

```text
data/processed/powerbi_predictions.csv
```

## Ficheros generados

### `processed_events.jsonl`
Contiene todos los eventos procesados por el consumidor.

### `powerbi_events.csv`
Contiene los eventos preparados para el dashboard operativo en Power BI.

### `powerbi_predictions.csv`
Contiene los resultados de la parte predictiva para Power BI.

## API REST

La API ofrece los siguientes endpoints principales:

### `GET /`
Estado general de la API.

### `GET /events`
Lista de eventos procesados.

### `GET /events/latest`
Últimos eventos registrados.

### `GET /anomalies`
Eventos marcados como anómalos.

### `GET /machines/{machine_id}`
Eventos asociados a una máquina concreta.

### `GET /stats/summary`
Resumen estadístico del sistema:
- total de eventos
- total de anomalías
- tasa de anomalías
- máquinas registradas
- causas de anomalía más frecuentes

## Visualización en Power BI

La aplicación genera dos archivos CSV para su explotación visual:

### `powerbi_events.csv`
Usado para el dashboard operativo:
- total de eventos
- total de anomalías
- temperatura por tiempo
- vibración por tiempo
- anomalías por máquina
- tabla de últimos eventos

### `powerbi_predictions.csv`
Usado para el dashboard predictivo:
- total de predicciones
- anomalías predichas
- probabilidad media de anomalía
- anomalías predichas por máquina
- probabilidad predicha por tiempo
- comparación entre anomalía real y predicha

## Parte predictiva

La parte predictiva se ha desarrollado con Spark MLlib.

### Variables de entrada
- `temperature`
- `vibration`
- `production_speed`
- `energy_consumption`

### Variable objetivo
- `anomaly`

### Resultado
El modelo calcula:
- clasificación de evento normal o anómalo
- probabilidad de anomalía

## Problemas conocidos

Durante el desarrollo se detectaron algunos problemas típicos:

- incompatibilidades entre versiones de `kafka-python`
- problemas de descarga de ciertas imágenes Docker
- necesidad de usar Java 21 para Spark
- warnings de Hadoop en Windows relacionados con `HADOOP_HOME` y `winutils.exe`

Como solución práctica, las predicciones del modelo se exportan a CSV para su análisis posterior en Power BI.

## Documentación oficial útil

- Apache Kafka: https://kafka.apache.org/documentation/
- Apache Spark: https://spark.apache.org/docs/latest/
- FastAPI: https://fastapi.tiangolo.com/
- Power BI: https://learn.microsoft.com/es-es/power-bi/
- MinIO: https://docs.min.io/enterprise/aistor-object-store/

## Resumen de uso rápido

1. Levantar Docker:
   ```bash
   docker compose up -d
   ```

2. Ejecutar productor:
   ```bash
   python .\producer\producer.py
   ```

3. Ejecutar consumidor:
   ```bash
   python .\consumer\consumer.py
   ```

4. Ejecutar API:
   ```bash
   uvicorn api.main:app --reload
   ```

5. Exportar datos para Power BI:
   ```bash
   python .\consumer\export_for_powerbi.py
   ```

6. Entrenar modelo predictivo:
   ```bash
   python .\ml\train_anomaly_model.py
   ```

7. Abrir Power BI y cargar:
   - `powerbi_events.csv`
   - `powerbi_predictions.csv`

## Finalidad del proyecto

Este proyecto demuestra cómo una solución basada en Kafka, Python, FastAPI, MinIO, Power BI y Spark MLlib puede utilizarse para simular un entorno de mantenimiento predictivo industrial. Aunque se trata de un prototipo, permite comprender de forma práctica los bloques principales de una arquitectura Big Data aplicada a IoT industrial.
