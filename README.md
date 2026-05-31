# Pipeline de Big Data e ETL: Previsão do Tempo Automatizada com GitHub Actions

Este projeto apresenta a implementação de um pipeline de Engenharia de Dados totalmente automatizado na nuvem (Cloud Computing). O processo consiste em extrair diariamente a previsão do tempo para os próximos 7 dias de forma autônoma, aplicar transformações de limpeza e enriquecimento, armazenar os dados em formato otimizado no Data Lake, atualizar as tabelas do Data Warehouse e refletir as atualizações em um painel de Business Intelligence (BI).

A arquitetura foi projetada com o objetivo de **eliminar dependências de execução local**, permitindo que todo o ciclo de ETL ocorra de forma agendada na nuvem de forma 100% gratuita.

---

##  Fluxo da Arquitetura

O pipeline é executado todos os dias de forma automatizada seguindo as etapas abaixo:


[API Open-Meteo] (Previsão do Tempo Diária)
       │
       ▼ (Extração via requests - Executado na Nuvem do GitHub)
[GitHub Actions] (Orquestrador / Servidor Linux Temporário)
       │
       ▼ (Transformações via Pandas / Conversão para Parquet)
[Backblaze B2] (Data Lake - Pasta /projeto-clima/processed)
       │
       ▼ (Carga automatizada via Service Account JSON)
[Google BigQuery] (Data Warehouse - Dataset weather_dw)
       │
       ▼ (Atualização Automática de Dados)
[Google Looker Studio] (Dashboard de BI - Gráficos de Linha e KPIs)

**Tecnologias e Ferramentas Utilizadas**

**Orquestração e Automação:** GitHub Actions (Máquinas virtuais Linux agendadas via regras cronometradas).

**Ingestão e ETL**: Python 3 (Bibliotecas requests, pandas, boto3, google-cloud-bigquery, pyarrow).

**Fonte de Dados:** Open-Meteo API (API meteorológica pública e aberta).

**Data Lake (Armazenamento):** Backblaze B2 Cloud Storage (10 GB gratuitos de armazenamento de objetos compatível com a API S3).

**Data Warehouse:** Google BigQuery Sandbox (Banco de dados analítico serverless).

**Business Intelligence:** Google Looker Studio (Visualização e geração de relatórios atualizados automaticamente).

**Segurança:** GitHub Secrets (Armazenamento criptografado de credenciais sensíveis).

**Segurança e Gerenciamento de Credenciais (GitHub Secrets)**

Para evitar a exposição pública de chaves sensíveis de acesso no repositório, o pipeline foi configurado para consumir variáveis criptografadas do GitHub Secrets. Foram cadastradas as seguintes variáveis no ambiente seguro do projeto:

**B2_KEY_ID:** ID de acesso da chave de aplicação do Backblaze B2.

**B2_APPLICATION_KEY:** Senha secreta da chave de aplicação do Backblaze B2.

**GCP_SA_KEY:** Conteúdo completo do arquivo JSON de credenciais da conta de serviço do Google Cloud.

**Estrutura dos Códigos do Pipeline**

**1. Script Principal de ETL (main.py)**

Este script executa a requisição HTTP na API, monta o DataFrame em Pandas, limpa e padroniza as colunas de dados climáticos, salva em Parquet e realiza a carga na nuvem.

**Inicio do Script Principal** 

import os

import io

import requests

import boto3

import pandas as pd

from google.cloud import bigquery

## 1. LEITURA SEGURA DAS CREDENCIAIS (GITHUB SECRETS)

B2_ENDPOINT = 'https://s3.us-east-005.backblazeb2.com'
B2_KEY_ID = os.environ.get("B2_KEY_ID")
B2_APPLICATION_KEY = os.environ.get("B2_APPLICATION_KEY")
BUCKET_NAME = 'vitor-bi-bigdata-datalake' 

## Recria o arquivo JSON de credenciais do Google temporariamente na memória do servidor do GitHub

gcp_key_json = os.environ.get("GCP_SA_KEY")
with open("temp_gcp_key.json", "w") as f:
    f.write(gcp_key_json)

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "temp_gcp_key.json"

## Inicializa os clientes

s3 = boto3.client(
    service_name='s3',
    endpoint_url=B2_ENDPOINT,
    aws_access_key_id=B2_KEY_ID,
    aws_secret_access_key=B2_APPLICATION_KEY
)

## 2. INGESTÃO (OPEN-METEO API)

LATITUDE = -23.5489
LONGITUDE = -46.6388
url = f"https://api.open-meteo.com/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&hourly=temperature_2m,relative_humidity_2m,precipitation&timezone=America%2FSao_Paulo"

response = requests.get(url)
if response.status_code == 200:
    dados_api = response.json()
else:
    raise Exception("Erro ao acessar API.")

## 3. ETL (Tratamento e Enriquecimento)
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

## 4. SALVAMENTO NO DATA LAKE (FORMATO PARQUET COMPRIMIDO)
caminho_local_parquet = 'clima_sao_paulo.parquet'
df_clima.to_parquet(caminho_local_parquet, index=False)
s3.upload_file(caminho_local_parquet, BUCKET_NAME, 'projeto-clima/processed/clima_sao_paulo.parquet')

## 5. CARGA NO DATA WAREHOUSE (GOOGLE BIGQUERY)
PROJECT_ID = 'summer-reducer-456821-p3' 
client = bigquery.Client(project=PROJECT_ID)
table_id = f"{PROJECT_ID}.weather_dw.dados_clima"

job_config = bigquery.LoadJobConfig(
    write_disposition="WRITE_TRUNCATE",
    source_format=bigquery.SourceFormat.PARQUET,
)
job = client.load_table_from_dataframe(df_clima, table_id, job_config=job_config)
job.result()

print("Pipeline executado de forma automatizada com sucesso!")

![Tabela Tratada no BigQuery](./img/Tabela%20-%20dados_clima%20-%20tratada%20-%20Database%20-%20weather_dw.png)


**2. Configuração de Automação do Servidor (clima-pipeline.yml)**

Salvo no repositório no caminho .github/workflows/clima-pipeline.yml, este arquivo configura as rotinas automáticas de execução no GitHub Actions, dispensando a necessidade de um arquivo extra requirements.txt.

**name: Pipeline de Clima Diário**

**on:**

 **schedule:**

    # Agenda a execução automática diária às 03:00 UTC (00:00 no horário de Brasília)
    - cron: '0 3 * * *'

  **workflow_dispatch:**

    # Permite rodar manualmente pelo painel do GitHub se desejado

**jobs:**

  **executar-etl:**  

  **runs-on: ubuntu-latest**

    steps:
    - name: Baixar o código do repositório
      uses: actions/checkout@v3

    - name: Configurar o Python 3.10
      uses: actions/setup-python@v4
      with:
        python-version: '3.10'

    - name: Instalar dependências do projeto
      run: |
        python -m pip install --upgrade pip
        pip install requests pandas boto3 google-cloud-bigquery pyarrow

    - name: Executar o Script ETL de Clima
      env:
        B2_KEY_ID: ${{ secrets.B2_KEY_ID }}
        B2_APPLICATION_KEY: ${{ secrets.B2_APPLICATION_KEY }}
        GCP_SA_KEY: ${{ secrets.GCP_SA_KEY }}
      run: python main.py

**Visualização de Negócios (Business Intelligence)**

Os dados atualizados de forma autônoma no BigQuery alimentam um painel dinâmico no Google Looker Studio, apresentando:

**Gráfico de Linha Temporal:** Exibição da oscilação de temperatura prevista hora a hora para os próximos 7 dias.

**KPIs de Clima:** Cartões dinâmicos indicando a temperatura máxima esperada para o período e a soma total de precipitação acumulada (chuva).

**Filtros de Período:** Permite a interação do usuário final para analisar janelas específicas de dias ou horas de forma responsiva.

![Dashboard de Clima no Looker Studio](./img/Relatorio%20-%20Projeto%20-%20API%20de%20Clima%20Publica.png)

**Conclusão e Resultados**

**Infraestrutura com Custo Zero:**

 Todo o pipeline é orquestrado e processado de forma gratuita, utilizando limites das contas free tier e servidores sob demanda do GitHub.

**Sem Infraestrutura Local:**

 O pipeline opera de forma independente do sistema operacional local do usuário, com as atualizações diárias agendadas ocorrendo mesmo com a máquina pessoal desligada.

**Gerenciamento de Custos e FinOps:**

 Configuração de regras de ciclo de vida (Lifecycle Rules) aplicadas diretamente no Data Lake para evitar acúmulo desnecessário de dados históricos antigos, mantendo a conta sempre sob controle.

**Licença**

Este projeto está sob a licença MIT. Sinta-se livre para utilizá-lo, modificá-lo e distribuí-lo.