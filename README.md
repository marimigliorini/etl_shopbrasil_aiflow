# Projeto ShopBrasil ETL

Este projeto consiste em um pipeline de dados ETL (Extract, Transform, Load) orquestrado pelo Apache Airflow, projetado para processar o catálogo de produtos da [Fake Store API](https://fakestoreapi.com/).

Ele faz parte da Atividade 01 da disciplina de Orquestração de Workflows da Pós PUC Minas.

## Pipeline:

- **Extração**: Busca de dados da API.

- **Processamento**: Mapeamento dinâmico (`Dynamic Task Mapping`) para cálculo de métricas por categoria, com limitação de concorrência via `Pools`.

- **Carga**: Inserção em banco de dados PostgreSQL com foco em idempotência.

## Pré-requisitos

- Docker e Docker Compose instalados.

## Execução:

1. **Subir os serviços:**
   ```bash
   docker-compose up -d
2. **Acessar o Airflow e configurar Pools:**

- URL: http://localhost:8080

- Usuário: admin

- Senha: admin

- Navegue até Admin > Pools e crie um pool chamado ecommerce_pool com 2 slots.

3. **Executar a DAG:**

A DAG shopbrasil_etl estará disponível no dashboard. Ative-a e clique em "Trigger DAG".
