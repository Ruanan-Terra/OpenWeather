# OpenWeather Data Pipeline

A personal data engineering project that collects current weather data for six Brazilian cities from the [OpenWeather API](https://openweathermap.org/api) and organizes it in an Azure data lake with bronze, silver and gold layers.

**Stack:** Python, PySpark, Apache Airflow, Docker, Azure Data Lake Storage Gen2, Parquet

## Architecture

```mermaid
flowchart LR
    API[OpenWeather API] -->|Python, requests| B[Bronze<br/>raw JSON]
    B -->|PySpark| S[Silver<br/>typed Parquet]
    S -->|PySpark| D[Gold<br/>dim_cidades]
    S -->|PySpark| F[Gold<br/>fact_meteorologia]
```

| Layer | Script | What it does | Output in the data lake |
| --- | --- | --- | --- |
| Bronze | `src/extract.py` | Gets the coordinates and current weather of each city | `bronze/weather_<city>.json` |
| Silver | `src/silver_layer.py` | Flattens the JSON, sets data types and converts timestamps | `silver/cleaned_weather` |
| Gold | `src/golden_layer.py` | Splits the data into a city dimension and a weather fact table | `gold/dim_cidades`, `gold/fact_meteorologia` |

Cities: Porto Alegre, São Paulo, Curitiba, Rio de Janeiro, Florianópolis and Guaíba.

## Orchestration

The Airflow DAG `openweather_medallion_pipeline` runs every hour. It runs bronze and then silver, each step in its own Docker container through `DockerOperator`. A second DAG, `openweather_bronze_ingestion`, runs only the bronze step.

The gold layer is run manually for now.

## Project structure

```
├── src/
│   ├── extract.py            # API to bronze
│   ├── silver_layer.py       # Bronze to silver
│   └── golden_layer.py       # Silver to gold
├── airflow-docker/
│   ├── dags/                 # Airflow DAGs
│   ├── config/airflow.cfg
│   └── docker-compose.yaml   # Local Airflow environment
├── notebooks/                # API exploration
├── Dockerfile                # Extractor image
├── Dockerfile.spark          # PySpark image (silver)
└── requirements.txt
```

## How to run

You need Docker, an OpenWeather API key and an Azure storage account (Data Lake Gen2) with a container named `datalake`.

**1. Clone the repository**

```bash
git clone https://github.com/Ruanan-Terra/OpenWeather.git
cd OpenWeather
```

**2. Set your storage account name** in the variable `storage_account_name`, in `src/silver_layer.py` and `src/golden_layer.py`.

**3. Create the file `airflow-docker/.env`**

```env
AIRFLOW_UID=50000
FERNET_KEY=<your Fernet key>
OPENWEATHER_API_KEY=<your API key>
AZURE_STORAGE_CONNECTION_STRING=<your connection string>
AZURE_STORAGE_KEY1=<your storage account key>
```

`.env` files are ignored by Git. Never commit your keys.

**4. Build the images used by the DAGs**

```bash
docker build -t openweather-extractor:latest .
docker build -f Dockerfile.spark -t openweather-spark:latest .
```

**5. Start Airflow**

```bash
cd airflow-docker
docker compose up airflow-init
docker compose up -d
```

Open `http://localhost:8080` and turn on the DAG `openweather_medallion_pipeline`.

**6. Build the gold layer** (needs Java, PySpark 3.5 and a `.env` file with `AZURE_STORAGE_KEY1` in the project root)

```bash
pip install pyspark==3.5.0 python-dotenv
python src/golden_layer.py
```

## Current limitations and next steps

- Each run overwrites the previous one, so the data lake keeps only the latest reading. Next step: partition bronze by date and hour, and append to the fact table.
- Add the gold layer to the Airflow DAG.
- Add data quality checks and automated tests.
- Move the storage account name to an environment variable.
