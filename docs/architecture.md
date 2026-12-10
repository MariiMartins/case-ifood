# Arquitetura

## Visão geral

```
 TLC (CloudFront, parquet)
        │  src/ingestion/landing.py   (requests, download atômico via .tmp + rename)
        ▼
 data/landing/{yellow,green}/*.parquet        arquivos originais, imutáveis
        │  src/ingestion/bronze.py    (PySpark: renomeia, converte tipos, adiciona metadados)
        ▼
 data/lake/bronze/trips   (Delta, partição taxi_type/ref_month)      tabela bronze.trips
        │  src/transformations/consumption.py   (regras de qualidade, seleção de colunas)
        ▼
 data/lake/consumption/trips   (Delta, partição taxi_type/ref_month) tabela consumption.trips
        │
        ▼
 Spark SQL  (analysis/queries.sql)
```

## Camadas

| Camada | Objetivo | Schema |
|---|---|---|
| landing | Guardar o dado original para reprocessamento e auditoria | O do TLC |
| bronze | Unificar yellow e green sem perder linhas | `VendorID int`, `passenger_count int`, `total_amount double`, `tpep_pickup_datetime timestamp`, `tpep_dropoff_datetime timestamp`, `taxi_type`, `ref_month`, `source_file`, `ingested_at` |
| consumption | Dado confiável para usuários finais | Igual à bronze, sem `source_file` e `ingested_at` |

## Fluxo de dados e reprocessamento

- Download: pula arquivos já existentes (`--force` em `download_all` para refazer).
- Bronze: `replaceWhere` por `taxi_type` e `ref_month` substitui só a partição recarregada, então reexecutar não duplica dados.
- Consumo: reconstruída por inteiro a partir da bronze (16 milhões de linhas, cerca de 10 s). Para volumes maiores, o mesmo `replaceWhere` por partição se aplica.

## Metadados

As tabelas são Delta externas, registradas na sessão com `CREATE TABLE ... USING DELTA LOCATION`. O dado e o log de transações (`_delta_log`) ficam em `data/lake`, então o schema é recuperável sem metastore. Em produção, o equivalente é Unity Catalog ou AWS Glue.

## Mapeamento para nuvem

| Local | AWS | Databricks |
|---|---|---|
| `data/landing` | S3 (bucket landing) | Volume / S3 |
| `data/lake/*` | S3 + Delta | Delta Tables |
| `spark_session.py` | EMR / Glue Job | Cluster (sessão já existe) |
| Docker local | Orquestração por Airflow / Step Functions | Workflows |

## Limitações conhecidas

- Não há orquestração nem agendamento; o pipeline roda sob demanda.
- Outliers de valor (`total_amount` máximo de 6.304,90 em yellow) e de duração (máximo de 10.029 min) são mantidos, porque não há critério objetivo para descartá-los.
- `passenger_count = 0` é mantido (ver README, seção de análise exploratória).
