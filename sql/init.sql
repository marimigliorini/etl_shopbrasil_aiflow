-- =============================================================================
-- Atividade Airflow
-- Inicialização do banco de dados de destino (postgres-lab)
-- Este script roda automaticamente na primeira vez que o container sobe
-- =============================================================================

-- Tabela principal onde o DAG vai inserir os dados
CREATE TABLE IF NOT EXISTS metricas_categorias (
    id               SERIAL PRIMARY KEY,
    categoria        VARCHAR(100) NOT NULL,
    preco_medio      NUMERIC(8, 4),
    preco_minimo     NUMERIC(8, 4),
    preco_maximo     NUMERIC(8, 4),
    qtd_produtos     NUMERIC(8, 4),
    data_referencia  TIMESTAMP NOT NULL,
    dag_run_id       VARCHAR(250)
);

-- Permissões
GRANT ALL ON ALL TABLES IN SCHEMA public TO lab;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO lab;

-- Mensagem de confirmação
DO $$ BEGIN
    RAISE NOTICE 'Banco labdb inicializado com sucesso!';
    RAISE NOTICE 'Tabelas: metricas_categorias';
END $$;
