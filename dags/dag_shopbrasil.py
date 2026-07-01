from __future__ import annotations

import logging
import requests
from typing import Dict
from datetime import timedelta

import pendulum
import pandas as pd
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

# =============================================================================
# Definição das funções de Callback
# =============================================================================


def task_success_callback(context):
    log.info(f"Sucesso na task: {context['task_instance_key_str']}")


def task_retry_callback(context):
    log.warning(f"Retry na task: {context['task_instance_key_str']}")


def task_failure_callback(context):
    task = context["task_instance_key_str"]
    exception = context["exception"]
    log.error(f"Falha na task: {task}. Erro: {exception}")


# =============================================================================
# Configurações do DAG (centralizadas para fácil ajuste)
# =============================================================================

POSTGRES_CONN_ID = "postgres_lab"  # Connection criada pelo airflow-init

DEFAULT_ARGS = {
    "owner": "lab",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,  # 2min → 4min → 8min
    "email_on_failure": False,
    "email_on_retry": False,
}


# =============================================================================
# DAG
# =============================================================================


@dag(
    dag_id="shopbrasil_etl",
    description="ETL: catálogo de produtos ShopBrasil",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 6, 28, tz="America/Sao_Paulo"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["atividade-1", "etl", "airflow"],
    max_active_runs=1,
)
def shopbrasil_etl():
    """
    Pipeline ETL do catálogo de produtos da ShopBrasil.
    """

    # =========================================================================
    # TASK 1: Buscar dados da API
    # =========================================================================
    @task(task_id="buscar_produtos")
    def buscar_produtos() -> list[Dict]:
        """
        Busca a lista de todos os produtos disponíveis.

        Retorna:
            list[dict] com os dados brutos
        """

        log.info("Buscando catálogo de produtos")

        url = "https://fakestoreapi.com/products"

        response = requests.get(url, timeout=30)
        response.raise_for_status()

        dados = response.json()

        log.info("Total de produtos coletadas: %d", len(dados))
        return dados

    # =========================================================================
    # TASK 2: Listar categorias de produtos
    # =========================================================================
    @task(task_id="listar_categorias")
    def listar_categorias(dados_brutos: list[Dict]) -> list:
        """
        Busca todas as categorias existentes.

        Retorna:
            list das categorias únicas existentes
        """
        log.info("Identificando categorias de produtos")

        categorias = [prod["category"] for prod in dados_brutos]

        log.info("Total de categorias existentes: %d", len(categorias))
        return list(set(categorias))

    # =========================================================================
    # TASK 3: Calcular métricas
    # =========================================================================
    @task(task_id="calcular_metricas", pool="ecommerce_pool")
    def calcular_metricas(
        dados_brutos: list[Dict], categoria: str
    ) -> list[Dict]:
        """
        Calcula as métricas por categoria de produto.

        Métricas:
            - Preço médio
            - Preço mínimo
            - Preço Máximo
            - Quantidade de produtos

        Retorna:
            list[dict] com os cálculos
        """

        log.info(
            "Iniciando o cálculo das métricas para a categoria %s", categoria
        )
        df = pd.DataFrame(dados_brutos)

        df = df.loc[df["category"] == categoria]

        df_metricas = df.groupby("category").agg(
            {"price": ["mean", "min", "max", "count"]}
        )
        df_metricas.columns = ["_".join(col) for col in df_metricas.columns]
        df_metricas.reset_index(inplace=True)

        df_metricas.rename(
            columns={
                "category": "categoria",
                "price_mean": "preco_medio",
                "price_min": "preco_minimo",
                "price_max": "preco_maximo",
                "price_count": "qtd_produtos",
            },
            inplace=True,
        )

        log.info("Métricas obtidas para a categoria %s", categoria)
        return df_metricas.round(2).to_dict(orient="records")

    # =========================================================================
    # TASK 4: Consolidar e adicionar coluna de data
    # =========================================================================
    @task(task_id="inserir_data")
    def inserir_data(dados: list[Dict]) -> list[Dict]:
        """
        Adiciona uma coluna com a data de referência do processamento.

        Retorna:
            list[dict] com os cálculos das métricas adicionado da data de referência
        """

        df = pd.DataFrame([item[0] for item in dados])

        df["data_referencia"] = pd.Timestamp.now(
            tz="America/Sao_Paulo"
        ).strftime("%Y-%m-%dT%H:%M:%S")

        log.info("Data de referência adicionada")
        return df.to_dict(orient="records")

    # =========================================================================
    # TASK 5: Carregar no PostgreSQL
    # =========================================================================
    @task(
        task_id="salvar_resultados",
        on_success_callback=task_success_callback,
        on_retry_callback=task_retry_callback,
        on_failure_callback=task_failure_callback,
    )
    def salvar_resultados(registros: list[dict], **context) -> int:
        """
        Insere os registros no PostgreSQL usando PostgresHook.

        Features demonstradas:
          - PostgresHook (abstração de Connection)
          - Idempotência via DELETE antes do INSERT
          - dag_run_id nos registros para rastreabilidade

        Retorna:
            Número de registros inseridos
        """

        run_id = context["run_id"]
        data_execucao = context["ds"]

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        try:
            # Idempotência: apagar registros desta data antes de reinserir
            # (seguro para reexecutar sem duplicar)
            cur.execute(
                "DELETE FROM metricas_categorias WHERE DATE(data_referencia) = %s",
                (data_execucao,),
            )
            deletados = cur.rowcount
            if deletados > 0:
                log.info(
                    "Idempotência: %d registros anteriores removidos para %s",
                    deletados,
                    data_execucao,
                )

            # INSERT em lote
            insert_sql = """
                INSERT INTO metricas_categorias (categoria, preco_medio, preco_minimo, preco_maximo, qtd_produtos, data_referencia, dag_run_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """
            valores = [
                (
                    r["categoria"],
                    r["preco_medio"],
                    r["preco_minimo"],
                    r["preco_maximo"],
                    r["qtd_produtos"],
                    r["data_referencia"],
                    run_id,
                )
                for r in registros
            ]
            cur.executemany(insert_sql, valores)
            conn.commit()

            total = len(valores)
            log.info(
                "✓ %d registros inseridos na tabela 'metricas_categorias'",
                total,
            )
            log.info("  run_id: %s | data: %s", run_id, data_execucao)

            return total

        except Exception as e:
            conn.rollback()
            log.error("Erro ao inserir no banco: %s", e)
            raise
        finally:
            cur.close()
            conn.close()

    # =========================================================================
    # TASK 6: Verificar resultado
    # =========================================================================
    @task(task_id="verificar")
    def verificar(total_inserido: int, **context) -> None:
        """
        Valida que os dados foram inseridos corretamente.
        """

        run_id = context["run_id"]
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        # Consulta de verificação
        resultado = hook.get_first(
            "SELECT COUNT(*) FROM metricas_categorias WHERE dag_run_id = %s",
            parameters=(run_id,),
        )
        count = resultado[0]

        log.info("=== VERIFICAÇÃO ===")
        log.info(
            "Registros na tabela para %s: %d (esperado: %d)",
            run_id,
            count,
            total_inserido,
        )

        if count != total_inserido:
            raise ValueError(
                f"Verificação falhou! Inseridos={total_inserido}, encontrados={count}"
            )

        log.info("✓ Verificação OK!")

    # =========================================================================
    # Pipeline
    # =========================================================================

    # Task Group de ingestão
    with TaskGroup("extracao_dados") as tg_extracao:
        dados_brutos = buscar_produtos()
        categorias = listar_categorias(dados_brutos)

    # Task Group de processamento
    with TaskGroup("processamento_dados") as tg_processamento:
        metricas = calcular_metricas.partial(dados_brutos=dados_brutos).expand(
            categoria=categorias
        )
        registros = inserir_data(metricas)

    with TaskGroup("escrita_dados") as tg_escrita:
        total = salvar_resultados(registros)
        verificar(total)


# Instanciar o DAG (obrigatório no módulo)
dag_instance = shopbrasil_etl()
