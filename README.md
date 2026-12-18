# Coletor PNCP

Coleta contratações e contratos do PNCP (API pública, sem chave) e grava em PostgreSQL,
com partições mensais e retenção automática de 12 meses.

## Modalidades coletadas

Somente estas:

| Código | Modalidade | Observação |
|---|---|---|
| 4 | Concorrência - Eletrônica | |
| 5 | Concorrência - Presencial | |
| 6 | Pregão - Eletrônico | |
| 7 | Pregão - Presencial | |
| 8 | Dispensa | só com `modoDisputaId = 4` ("Dispensa Com Disputa") |
| 9 | Inexigibilidade | |
| 12 | Credenciamento | |

O endpoint `/contratos` não filtra por modalidade. Por isso o coletor só grava o contrato
quando a compra de origem (`numeroControlePncpCompra`) é de uma dessas modalidades.

## Endpoints usados

| Uso | URL |
|---|---|
| Lista por publicação | `GET https://pncp.gov.br/api/consulta/v1/contratacoes/publicacao` (50 por página, janelas de 30 dias) |
| Lista por atualização | `GET https://pncp.gov.br/api/consulta/v1/contratacoes/atualizacao` |
| Contratos | `GET https://pncp.gov.br/api/consulta/v1/contratos` (500 por página) |
| Detalhe da compra | `GET https://pncp.gov.br/api/consulta/v1/orgaos/{cnpj}/compras/{ano}/{seq}` |
| Itens, arquivos, histórico, atas | `GET https://pncp.gov.br/api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{seq}/{sub}` |
| Resultados | `GET https://pncp.gov.br/api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{seq}/itens/{n}/resultados` |

Os sub-endpoints devolvem **HTTP 403** na base `/api/consulta/v1`. Os mesmos caminhos são
públicos na base `/api/pncp/v1`, e o coletor usa essa base para eles. `resultados` só
existe por item, então o coletor consulta os itens com `temResultado = true`.

## Modos

```bash
python coletor.py incremental          # desde o dia da última execução até hoje
python coletor.py historico 365        # carga inicial dos últimos 365 dias
python coletor.py manual 82827148000169-1-000089/2026
python coletor.py dry [dias]           # só consulta a API e imprime contagens, sem banco
```

Variáveis de ambiente:

- `DATABASE_URL`: obrigatória, exceto no `dry`. Aceita `?sslmode=require`.
- `WORKERS`: requisições paralelas no detalhamento (padrão 6).
- `DETALHAR=0`: desliga o detalhamento (itens, arquivos etc.) e grava só a lista.

O upsert usa a chave `numero_controle_pncp + data_publicacao`. O detalhamento só roda
quando a compra é nova ou mudou de `dataAtualizacaoGlobal`. HTTP 429 e 5xx são repetidos
com backoff exponencial, até 5 tentativas.

## Deploy: Supabase + GitHub Actions

### 1. Banco no Supabase

> **Em produção hoje: Neon**, projeto `coletor-pncp` (`cold-dew-54147048`), em São Paulo.
> O compute tem `cron.database_name = neondb` e `pg_cron` nas preload libraries, e desliga
> após 5 minutos parado. Por isso o coletor também roda `partman.run_maintenance_proc()`
> no fim de cada `incremental`. A string de conexão local fica em `.env`, que não vai
> para o git.

Para montar no Supabase:

1. Crie um projeto em <https://supabase.com>.
2. Em **Database → Extensions**, habilite `pg_partman` e `pg_cron`.
3. Em **SQL Editor**, rode o `schema.sql` e depois o `cron.sql`.
4. Em **Connect → Connection string → URI**, copie a string do **Session pooler**
   (porta 5432; o GitHub Actions não tem IPv6, então a conexão direta não funciona) e
   coloque a senha do banco no lugar de `[YOUR-PASSWORD]`. Acrescente `?sslmode=require`.

> **Atenção ao tamanho.** O plano gratuito do Supabase tem 500 MB. Doze meses dessas
> modalidades com itens, arquivos e histórico em JSON devem passar disso. Antes da carga
> histórica, decida entre o plano pago ou `DETALHAR=0`, que grava só a lista.

### 2. GitHub

1. Repositório privado: <https://github.com/rodrigosartor-boop/coletor-pncp>.
2. Em **Settings → Secrets and variables → Actions → New repository secret**, crie
   `DATABASE_URL` com a string do passo 1.4.
3. Em **Actions → Coletor PNCP → Run workflow**, rode `historico 365` uma vez.
   - A carga antiga grava **só a lista** de compras e contratos, sem itens, arquivos nem
     histórico (`HISTORICO_DETALHAR=0`). Compras antigas atualizadas depois são detalhadas
     pelo incremental.
   - Cada dia leva cerca de 7 minutos, porque a API demora vários segundos por página e o
     coletor busca 4 páginas em paralelo (`PAGINAS_PARALELAS`).
   - A carga vai **de hoje para trás**: os dados recentes chegam primeiro e não se gasta
     tempo com dias perto de sair pela retenção. O progresso é salvo dia a dia em
     `coletor_estado.historico_concluido_desde`, que guarda o dia mais antigo já carregado.
   - A retenção do `pg_partman` apaga um mês inteiro de uma vez: a partição de um mês sai
     quando o mês todo passa de 12 meses (dezembro de 2025 sai em 01/01/2027).
   - O primeiro disparo coleta por até 320 minutos (`HISTORICO_MINUTOS`). Depois, cada
     incremental avança mais 90 minutos (`HISTORICO_MINUTOS_INCREMENTAL`).
   - Enquanto houver dias pendentes, cada execução dispara a próxima sozinha (passo
     "Continuar carga historica" do workflow, com 280 minutos de histórico), porque o cron do
     GitHub pode atrasar horas. A cadeia para quando a carga termina.
   - Se a API falhar, o dia fica para a execução seguinte, sem derrubar o resto.
   - Medidas: cerca de 3.300 compras por dia. Com detalhe são cerca de 17 MB por dia; só a lista ocupa bem menos.
   - O repositório é **público** porque Actions em repositório privado gratuito tem só
     2.000 minutos por mês, e este coletor precisa de mais. A senha do banco fica só no secret.
4. A partir daí o cron `17 */2 * * *` (a cada 2 horas, no minuto 17) roda `incremental` sozinho.

### 3. Conferir

```sql
SELECT modalidade_id, count(*) FROM compra GROUP BY 1 ORDER BY 1;
SELECT * FROM coletor_estado;
SELECT * FROM cron.job;
SELECT parent_table, retention, retention_keep_table FROM partman.part_config;
```

## Próximo passo (opcional)

Enriquecer os PDFs da coluna `arquivos` com modelos `:free` do OpenRouter. Ainda não implementado.
