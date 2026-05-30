import os
import io
import json
import requests
import boto3
import pandas as pd
from google.cloud import bigquery

# ==========================================
# 1. LEITURA SEGURA DAS CREDENCIAIS (GITHUB SECRETS)
# ==========================================
B2_ENDPOINT = 'https://s3.us-east-005.backblazeb2.com'
B2_KEY_ID = os.environ.get("B2_KEY_ID")
B2_APPLICATION_KEY = os.environ.get("B2_APPLICATION_KEY")
BUCKET_NAME = 'vitor-bi-bigdata-datalake' # Substitua pelo nome do seu bucket fixo

# Recria o arquivo JSON de credenciais do Google temporariamente na memória do servidor do GitHub
gcp_key_json = os.environ.get("GCP_SA_KEY")
with open("temp_gcp_key.json", "w") as f:
    f.write(gcp_key_json)

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "temp_gcp_key.json"

# Inicializa os clientes
s3 = boto3.client(
    service_name='s3',
    endpoint_url=B2_ENDPOINT,
    aws_access_key_id=B2_KEY_ID,
    aws_secret_access_key=B2_APPLICATION_KEY
)

# ==========================================
# 2. INGESTÃO
# ==========================================
LATITUDE = -23.5489
LONGITUDE = -46.6388
url = f"https://api.open-meteo.com/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&hourly=temperature_2m,relative_humidity_2m,precipitation&timezone=America%2FSao_Paulo"

response = requests.get(url)
if response.status_code == 200:
    dados_api = response.json()
else:
    raise Exception("Erro ao acessar API.")

# ==========================================
# 3. ETL
# ==========================================
dados_horarios = dados_api['hourly']
df_clima = pd.DataFrame({
    'data_hora': pd.to_datetime(dados_horarios['time']),
    'temperatura': dados_horarios['temperature_2m'],
    'umidade': dados_horarios['relative_humidity_2m'],
    'precipitacao': dados_horarios['precipitation']
})
df_clima['cidade'] = 'Sao Paulo'
df_clima['latitude'] = LATITUDE
df_clima['longitude'] = LONGITUDE
df_clima['temperatura'] = df_clima['temperatura'].round(1)

# ==========================================
# 4. SALVAMENTO NO DATA LAKE
# ==========================================
caminho_local_parquet = 'clima_sao_paulo.parquet'
df_clima.to_parquet(caminho_local_parquet, index=False)
s3.upload_file(caminho_local_parquet, BUCKET_NAME, 'projeto-clima/processed/clima_sao_paulo.parquet')

# ==========================================
# 5. CARGA NO DATA WAREHOUSE
# ==========================================
PROJECT_ID = 'summer-reducer-456821-p3' # Substitua pelo seu ID de projeto
client = bigquery.Client(project=PROJECT_ID)
table_id = f"{PROJECT_ID}.weather_dw.dados_clima"

job_config = bigquery.LoadJobConfig(
    write_disposition="WRITE_TRUNCATE",
    source_format=bigquery.SourceFormat.PARQUET,
)
job = client.load_table_from_dataframe(df_clima, table_id, job_config=job_config)
job.result()

print("Pipeline executado de forma automatizada com sucesso!")
