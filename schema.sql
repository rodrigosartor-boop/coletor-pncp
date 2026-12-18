-- Schema do Coletor PNCP (PostgreSQL 15+/Supabase, pg_partman 5.x, pg_cron)
-- Rode uma vez no SQL Editor do Supabase.

CREATE SCHEMA IF NOT EXISTS partman;
CREATE EXTENSION IF NOT EXISTS pg_partman SCHEMA partman;
CREATE EXTENSION IF NOT EXISTS pg_cron;

-- ------------------------------------------------------------ compra
CREATE TABLE IF NOT EXISTS public.compra (
    numero_controle_pncp     text        NOT NULL,
    data_publicacao          timestamp   NOT NULL,
    cnpj_orgao               text,
    ano_compra               int,
    sequencial_compra        int,
    modalidade_id            int,
    modo_disputa_id          int,
    situacao_id              int,
    objeto                   text,
    uf                       text,
    municipio                text,
    valor_total_estimado     numeric(20,4),
    valor_total_homologado   numeric(20,4),
    data_atualizacao_global  timestamp,
    dados                    jsonb       NOT NULL,   -- registro completo da API
    itens                    jsonb,
    resultados               jsonb,
    arquivos                 jsonb,
    historico                jsonb,
    atas                     jsonb,
    detalhado_em             timestamptz,
    coletado_em              timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (numero_controle_pncp, data_publicacao)
) PARTITION BY RANGE (data_publicacao);

CREATE INDEX IF NOT EXISTS compra_ncp_idx        ON public.compra (numero_controle_pncp);
CREATE INDEX IF NOT EXISTS compra_modalidade_idx ON public.compra (modalidade_id, data_publicacao);
CREATE INDEX IF NOT EXISTS compra_uf_idx         ON public.compra (uf, municipio);
CREATE INDEX IF NOT EXISTS compra_orgao_idx      ON public.compra (cnpj_orgao);

-- ------------------------------------------------------------ contrato
CREATE TABLE IF NOT EXISTS public.contrato (
    numero_controle_pncp         text        NOT NULL,
    data_publicacao              timestamp   NOT NULL,
    numero_controle_pncp_compra  text,
    cnpj_orgao                   text,
    ni_fornecedor                text,
    nome_fornecedor              text,
    objeto                       text,
    valor_global                 numeric(20,4),
    data_assinatura              date,
    data_vigencia_inicio         date,
    data_vigencia_fim            date,
    data_atualizacao_global      timestamp,
    dados                        jsonb       NOT NULL,
    coletado_em                  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (numero_controle_pncp, data_publicacao)
) PARTITION BY RANGE (data_publicacao);

CREATE INDEX IF NOT EXISTS contrato_compra_idx     ON public.contrato (numero_controle_pncp_compra);
CREATE INDEX IF NOT EXISTS contrato_fornecedor_idx ON public.contrato (ni_fornecedor);

-- ------------------------------------------------------------ estado do coletor
CREATE TABLE IF NOT EXISTS public.coletor_estado (
    chave         text PRIMARY KEY,
    valor         text,
    atualizado_em timestamptz DEFAULT now()
);

-- ------------------------------------------------------------ pg_partman
-- Particoes mensais desde 12 meses atras + 4 meses a frente.
SELECT partman.create_parent(
    p_parent_table    := 'public.compra',
    p_control         := 'data_publicacao',
    p_interval        := '1 month',
    p_premake         := 4,
    p_start_partition := to_char(date_trunc('month', now() - interval '12 months'), 'YYYY-MM-DD')
)
WHERE NOT EXISTS (SELECT 1 FROM partman.part_config WHERE parent_table = 'public.compra');

SELECT partman.create_parent(
    p_parent_table    := 'public.contrato',
    p_control         := 'data_publicacao',
    p_interval        := '1 month',
    p_premake         := 4,
    p_start_partition := to_char(date_trunc('month', now() - interval '12 months'), 'YYYY-MM-DD')
)
WHERE NOT EXISTS (SELECT 1 FROM partman.part_config WHERE parent_table = 'public.contrato');

-- Retencao: particoes com mais de 12 meses sao apagadas (DROP), nao apenas desanexadas.
UPDATE partman.part_config
   SET retention = '12 months',
       retention_keep_table = false,
       infinite_time_partitions = true
 WHERE parent_table IN ('public.compra', 'public.contrato');

-- ------------------------------------------------------------ pg_cron
-- Manutencao diaria as 03:00 (horario do servidor; no Supabase e UTC = 00:00 de Brasilia).
SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = 'partman-manutencao';
SELECT cron.schedule('partman-manutencao', '0 3 * * *', $$CALL partman.run_maintenance_proc()$$);
