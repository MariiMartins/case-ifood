# Case Técnico Data Architect - iFood

Pipeline de ingestão dos dados de corridas de táxi de NY (TLC), Janeiro a Maio de 2023, em um Data Lake local com Delta Lake e PySpark, e as análises pedidas no case.

## Estrutura

```
├─ src/
│  ├─ config.py                  # caminhos, período, URLs
│  ├─ ingestion/landing.py       # download dos parquet originais (landing zone)
│  ├─ ingestion/bronze.py        # landing -> bronze (Delta, schema unificado)
│  ├─ transformations/consumption.py  # bronze -> consumo (limpeza + colunas finais)
│  ├─ utils/spark_session.py     # SparkSession com Delta
│  └─ pipeline.py                # orquestra as etapas
├─ analysis/
│  ├─ queries.sql                # respostas em SQL
│  └─ analysis.py                # executa o SQL e imprime os resultados
├─ tests/                        # testes do ambiente Spark/Delta
├─ docker/ + docker-compose.yml  # ambiente com Java 17 + Python 3.11
└─ docs/architecture.md
```

## Arquitetura

```
TLC (parquet) -> landing/ (arquivos originais) -> bronze (Delta) -> consumption (Delta) -> SQL
```

| Camada | Conteúdo |
|---|---|
| landing | Parquet originais, intocados (yellow e green, 5 meses) |
| bronze | Delta particionada por `taxi_type`/`ref_month`; schema unificado, sem descartar linhas; guarda `source_file` e `ingested_at` |
| consumption | Delta com `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `taxi_type`, `ref_month`, após regras de qualidade |

Tabelas expostas para SQL: `bronze.trips` e `consumption.trips`.

## Como executar

Requisitos: Docker (ou Python 3.11 + Java 17 locais).

```bash
docker compose up -d --build
docker compose exec spark python -m src.pipeline      # baixa, ingere e modela
docker compose exec spark python -m analysis.analysis # respostas das perguntas
```

Os dados ficam em `./data/` (ignorado pelo git). O pipeline é idempotente: reexecutar substitui apenas as partições recarregadas e não baixa de novo arquivos já existentes.

## Decisões técnicas

- **Delta Lake sobre Parquet puro**: transações ACID, `replaceWhere` para cargas idempotentes por partição e evolução de schema controlada.
- **Ambiente local em vez de Databricks Community Edition**: a Community Edition foi descontinuada para novos usuários e não permite versionar o ambiente. Com Docker o avaliador reproduz tudo com três comandos. O código é PySpark/Delta padrão e roda em Databricks sem mudanças, exceto `spark_session.py`.
- **Medallion (landing/bronze/consumo)**: separa o dado bruto (reprocessável) das regras de negócio.
- **Schema unificado na bronze**: os arquivos variam em tipo (`passenger_count` double/long) e yellow/green usam prefixos diferentes (`tpep_`/`lpep_`). Cada arquivo é normalizado individualmente, o que evita falhas de merge de schema.
- **Green incluído**: a pergunta 2 pede "toda a frota". Yellow e green entram, com a coluna `taxi_type`. FHV/FHVHV não fazem parte do dataset de táxis e ficaram de fora.
- **Catálogo**: tabelas Delta externas registradas por `CREATE TABLE ... USING DELTA LOCATION`. Para produção, o equivalente seria Unity Catalog ou Glue.

### Regras de qualidade (camada de consumo)

1. Remove registros com pickup, dropoff ou `total_amount` nulos.
2. Remove corridas com pickup fora do mês do arquivo (o TLC publica datas de outros anos).
3. Remove dropoff anterior ao pickup.
4. Remove `total_amount` negativo (estornos/ajustes).
5. `passenger_count` negativo vira nulo. Nulos não são preenchidos, e o `AVG` os ignora.

### Interpretação das perguntas

- **P1**: "média de valor total recebido em um mês" foi interpretada como a média de `total_amount` por corrida, em cada mês, para yellow. A receita total do mês aparece ao lado, e há também a média geral de Jan-Mai.
- **P2**: média de `passenger_count` por hora do pickup, em maio, yellow + green.

## Análise exploratória

Script: `python -m analysis.exploration` (executa sobre a bronze). Principais achados, que embasam as regras de qualidade:

| Problema | Yellow | Green |
|---|---|---|
| `total_amount` < 0 | 141.407 (0,87%) | 916 (0,27%) |
| Pickup fora do mês do arquivo | 437 | 48 |
| Dropoff anterior ao pickup | 795 | 0 |
| `passenger_count` nulo | 428.665 (2,65%) | 22.896 (6,74%) |
| `passenger_count` = 0 | 273.481 (1,69%) | 2.407 (0,71%) |
| `passenger_count` > 6 | 112 | 30 |

- O `total_amount` negativo é o maior motivo de descarte e corresponde a estornos e ajustes, não a corridas.
- p99 de `total_amount` é US$ 102,91 em yellow, mas o máximo é US$ 6.304,90. A duração máxima é 10.029 minutos (cerca de 7 dias). Esses extremos foram mantidos por não haver critério objetivo de corte.
- `passenger_count` é nulo com mais frequência em green (6,74%). Os nulos não são preenchidos e ficam fora do `AVG`.
- **Ponto de atenção na P2:** `passenger_count = 0` (1,7% em yellow) foi mantido e entra na média, o que a puxa levemente para baixo. Se o zero for tratado como valor ausente, as médias da P2 sobem.
- Yellow responde por 98% das corridas, então a P2 ("toda a frota") é dominada por yellow.

## Resultados

Execução: 16.526.016 linhas na bronze, 16.382.417 no consumo (0,9% removido pelas regras de qualidade).

### P1: média de `total_amount` por corrida, yellow

| Mês | Corridas | Média (US$) | Receita total (US$) |
|---|---|---|---|
| 2023-01 | 3.041.511 | 27,44 | 83,5 mi |
| 2023-02 | 2.888.724 | 27,33 | 79,0 mi |
| 2023-03 | 3.373.460 | 28,26 | 95,3 mi |
| 2023-04 | 3.258.301 | 28,76 | 93,7 mi |
| 2023-05 | 3.481.754 | 29,46 | 102,6 mi |

Média geral de janeiro a maio: **US$ 28,30**.

### P2: média de passageiros por hora de pickup, maio (yellow + green)

| Hora | Média | Hora | Média | Hora | Média | Hora | Média |
|---|---|---|---|---|---|---|---|
| 0 | 1,411 | 6 | 1,235 | 12 | 1,347 | 18 | 1,358 |
| 1 | 1,421 | 7 | 1,253 | 13 | 1,354 | 19 | 1,368 |
| 2 | 1,437 | 8 | 1,265 | 14 | 1,360 | 20 | 1,380 |
| 3 | 1,434 | 9 | 1,283 | 15 | 1,371 | 21 | 1,401 |
| 4 | 1,388 | 10 | 1,318 | 16 | 1,370 | 22 | 1,410 |
| 5 | 1,265 | 11 | 1,333 | 17 | 1,362 | 23 | 1,406 |

A média sobe na madrugada (pico às 2h, 1,437), provavelmente por corridas de lazer em grupo, e cai no início da manhã (mínimo às 6h, 1,235), quando predominam deslocamentos individuais ao trabalho. Esta explicação é uma hipótese, os dados não a comprovam.
