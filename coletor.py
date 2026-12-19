#!/usr/bin/env python3
"""Coletor PNCP -> PostgreSQL.

Modos:
  python coletor.py incremental        # desde a ultima execucao (padrao do cron)
  python coletor.py historico <dias>   # carga dos ultimos N dias, janelas de 30 dias
  python coletor.py manual <id>        # uma compra pelo numeroControlePNCP
  python coletor.py dry [dias]         # so consulta a API e imprime contagens (sem banco)

Modalidades coletadas (somente estas):
  4  Concorrencia - Eletronica      5  Concorrencia - Presencial
  6  Pregao - Eletronico            7  Pregao - Presencial
  8  Dispensa  (apenas modoDisputaId = 4, "Dispensa Com Disputa")
  9  Inexigibilidade               12  Credenciamento

Contratos (/contratos nao filtra por modalidade): so sao gravados os contratos cuja
compra de origem e de uma dessas modalidades.
"""
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta

CONSULTA = "https://pncp.gov.br/api/consulta/v1"
# Os sub-endpoints (itens, arquivos, historico, atas, resultados) devolvem 403 na base
# /api/consulta. Os mesmos caminhos sao publicos (GET, sem chave) na base /api/pncp.
PNCP = "https://pncp.gov.br/api/pncp/v1"

MODALIDADES = {4: "Concorrencia - Eletronica", 5: "Concorrencia - Presencial",
               6: "Pregao - Eletronico", 7: "Pregao - Presencial",
               8: "Dispensa com Disputa", 9: "Inexigibilidade", 12: "Credenciamento"}
DISPENSA, MODO_DISPENSA_COM_DISPUTA = 8, 4

PAG_CONTRATACOES = 50   # maximo aceito pela API
PAG_CONTRATOS = 500     # maximo aceito pela API
JANELA_DIAS = 30
RETENCAO_DIAS = 366
MAX_TENTATIVAS = 5
WORKERS = int(os.getenv("WORKERS", "6"))
PAGINAS_PARALELAS = int(os.getenv("PAGINAS_PARALELAS", "4"))
DETALHAR = os.getenv("DETALHAR", "1") == "1"
# Tempo de carga historica por execucao (GitHub Actions corta o job em 6h; cron a cada 2h)
HISTORICO_MINUTOS = int(os.getenv("HISTORICO_MINUTOS", "320"))
HISTORICO_MINUTOS_INCREMENTAL = int(os.getenv("HISTORICO_MINUTOS_INCREMENTAL", "90"))
# Carga antiga so com a lista (sem itens/arquivos/historico): ~1 requisicao por 50 compras.
# Compras antigas que forem atualizadas depois sao detalhadas pelo incremental.
HISTORICO_DETALHAR = os.getenv("HISTORICO_DETALHAR", "0") == "1"
# teto do detalhamento por execucao: o que passar fica so com os dados da lista
# (detalhado_em vazio) e e detalhado quando reaparecer numa execucao seguinte
DETALHE_MINUTOS = int(os.getenv("DETALHE_MINUTOS", "60"))
# tempo total da execucao (o job do GitHub e encerrado aos 350 min)
EXECUCAO_MINUTOS = int(os.getenv("EXECUCAO_MINUTOS", "330"))
INICIO = time.monotonic()
_DETALHE_ATE = [INICIO + DETALHE_MINUTOS * 60]

logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("coletor")


# ---------------------------------------------------------------- HTTP
_HOST_WWW = [os.environ.get("PNCP_WWW") == "1"]


def http_get(url, params=None):
    """GET com backoff exponencial em 429/5xx/timeout. Devolve JSON, ou None em 204/404."""
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        if _HOST_WWW[0]:
            url = url.replace("https://pncp.gov.br/", "https://www.pncp.gov.br/", 1)
        req = urllib.request.Request(url, headers={"Accept": "application/json",
                                                   "User-Agent": "coletor-pncp/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                corpo = r.read()
                return json.loads(corpo) if corpo else None
        except urllib.error.HTTPError as e:
            if e.code in (204, 404):
                return None
            if e.code == 429 or e.code >= 500:
                espera = int(e.headers.get("Retry-After") or 0) or 5 * 2 ** (tentativa - 1)
                log.warning("HTTP %s em %s (tentativa %d/%d), aguardando %ss",
                            e.code, url, tentativa, MAX_TENTATIVAS, espera)
                time.sleep(espera)
                continue
            raise RuntimeError(f"HTTP {e.code} em {url}: {e.read()[:300]!r}") from e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            # o certificado de pncp.gov.br ja saiu emitido so para www.pncp.gov.br
            # (19/12/2026): mesma API, outro nome; troca e tenta de novo na hora
            if "CERTIFICATE_VERIFY_FAILED" in str(e) and not _HOST_WWW[0]:
                _HOST_WWW[0] = True
                log.warning("certificado de pncp.gov.br invalido; usando www.pncp.gov.br")
                continue
            espera = 2 ** tentativa
            log.warning("Falha de rede em %s: %s (tentativa %d/%d), aguardando %ss",
                        url, e, tentativa, MAX_TENTATIVAS, espera)
            time.sleep(espera)
    raise RuntimeError(f"Desisti apos {MAX_TENTATIVAS} tentativas: {url}")


def ymd(d):
    return d.strftime("%Y%m%d")


def janelas(inicio, fim, dias=JANELA_DIAS):
    atual = inicio
    while atual <= fim:
        ate = min(atual + timedelta(days=dias - 1), fim)
        yield atual, ate
        atual = ate + timedelta(days=1)


def paginar(path, params, tamanho):
    """Le a pagina 1 e busca as demais em paralelo (a API leva varios segundos por pagina)."""
    d = http_get(CONSULTA + path, {**params, "pagina": 1, "tamanhoPagina": tamanho})
    if not d or d.get("empty") or not d.get("data"):
        return
    yield from d["data"]
    total = d.get("totalPaginas") or 1
    if total < 2:
        return
    with ThreadPoolExecutor(PAGINAS_PARALELAS) as ex:
        for pg in ex.map(lambda p: http_get(CONSULTA + path, {**params, "pagina": p, "tamanhoPagina": tamanho}),
                         range(2, total + 1)):
            if pg and pg.get("data"):
                yield from pg["data"]


def aceita(compra):
    m = compra.get("modalidadeId")
    if m not in MODALIDADES:
        return False
    return m != DISPENSA or compra.get("modoDisputaId") == MODO_DISPENSA_COM_DISPUTA


def contratacoes(endpoint, inicio, fim):
    """endpoint: 'publicacao' ou 'atualizacao'. Varre as modalidades em janelas de 30 dias."""
    for a, b in janelas(inicio, fim):
        for mod in MODALIDADES:
            n = 0
            for c in paginar(f"/contratacoes/{endpoint}",
                             {"dataInicial": ymd(a), "dataFinal": ymd(b),
                              "codigoModalidadeContratacao": mod}, PAG_CONTRATACOES):
                if aceita(c):
                    n += 1
                    yield c
            log.info("%s %s..%s modalidade %d: %d registros", endpoint, a, b, mod, n)


def contratos(inicio, fim):
    for a, b in janelas(inicio, fim):
        n = 0
        for c in paginar("/contratos", {"dataInicial": ymd(a), "dataFinal": ymd(b)}, PAG_CONTRATOS):
            n += 1
            yield c
        log.info("contratos %s..%s: %d registros", a, b, n)


# ---------------------------------------------------------------- detalhe
def partes_id(numero_controle):
    """'82827148000169-1-000089/2026' -> ('82827148000169', 2026, 89)"""
    m = re.fullmatch(r"(\d{14})-\d+-(\d+)/(\d{4})", numero_controle.strip())
    if not m:
        raise ValueError(f"numeroControlePNCP invalido: {numero_controle}")
    return m.group(1), int(m.group(3)), int(m.group(2))


def lista(url):
    d = http_get(url)
    return d if isinstance(d, list) else ([] if d is None else d.get("data", d))


def detalhar(cnpj, ano, seq):
    base = f"{PNCP}/orgaos/{cnpj}/compras/{ano}/{seq}"
    itens, pagina = [], 1
    while True:
        lote = lista(f"{base}/itens?pagina={pagina}&tamanhoPagina=500")
        itens += lote
        if len(lote) < 500:
            break
        pagina += 1
    resultados = []
    for it in itens:
        if it.get("temResultado"):
            for r in lista(f"{base}/itens/{it['numeroItem']}/resultados"):
                resultados.append(r)
    return {"itens": itens, "resultados": resultados,
            "arquivos": lista(f"{base}/arquivos"),
            "historico": lista(f"{base}/historico"),
            "atas": lista(f"{base}/atas")}


def compra_por_id(cnpj, ano, seq):
    return http_get(f"{CONSULTA}/orgaos/{cnpj}/compras/{ano}/{seq}")


# ---------------------------------------------------------------- banco
class Banco:
    """Conexao com reconexao automatica. Nenhuma transacao fica aberta durante chamadas
    HTTP: cada operacao abre, executa e faz commit (o Neon derruba conexoes paradas)."""

    def __init__(self, url):
        self.url, self.conn = url, None

    def _conn(self):
        import psycopg2
        if self.conn is None or self.conn.closed:
            self.conn = psycopg2.connect(self.url, keepalives=1, keepalives_idle=30,
                                         keepalives_interval=10, keepalives_count=5)
        return self.conn

    def executar(self, fn, autocommit=False):
        import psycopg2
        for tentativa in range(1, 4):
            try:
                conn = self._conn()
                conn.autocommit = autocommit
                with conn.cursor() as cur:
                    r = fn(cur)
                if not autocommit:
                    conn.commit()
                return r
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                log.warning("conexao com o banco caiu (%s), reconectando (tentativa %d/3)",
                            str(e).strip(), tentativa)
                self.close()
                time.sleep(2 * tentativa)
        raise RuntimeError("banco indisponivel apos 3 tentativas")

    def consultar(self, sql, params=None):
        return self.executar(lambda cur: (cur.execute(sql, params), cur.fetchall())[1])

    def gravar(self, comandos):
        """comandos: lista de (sql, params), gravados numa unica transacao."""
        def fn(cur):
            for sql, p in comandos:
                cur.execute(sql, p)
        self.executar(fn)

    def close(self):
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None


def conectar():
    url = os.environ.get("DATABASE_URL")
    if not url and os.path.exists(".env"):  # uso local; no GitHub vem do secret
        for linha in open(".env", encoding="utf-8"):
            if linha.startswith("DATABASE_URL="):
                url = linha.split("=", 1)[1].strip()
    if not url:
        sys.exit("DATABASE_URL nao definida")
    db = Banco(url)  # sslmode=require na propria URL e aceito
    db.gravar([("""CREATE TABLE IF NOT EXISTS coletor_estado (
                     chave text PRIMARY KEY, valor text, atualizado_em timestamptz DEFAULT now())""", None)])
    return db


def ts(v):
    return datetime.fromisoformat(v) if v else None


def dentro_retencao(data_pub):
    return data_pub and data_pub >= datetime.now() - timedelta(days=RETENCAO_DIAS)


SQL_COMPRA = """
INSERT INTO compra (numero_controle_pncp, data_publicacao, cnpj_orgao, ano_compra,
  sequencial_compra, modalidade_id, modo_disputa_id, situacao_id, objeto, uf, municipio,
  valor_total_estimado, valor_total_homologado, data_atualizacao_global, dados,
  itens, resultados, arquivos, historico, atas, detalhado_em, coletado_em)
VALUES (%(numero_controle_pncp)s, %(data_publicacao)s, %(cnpj_orgao)s, %(ano_compra)s,
  %(sequencial_compra)s, %(modalidade_id)s, %(modo_disputa_id)s, %(situacao_id)s, %(objeto)s,
  %(uf)s, %(municipio)s, %(valor_total_estimado)s, %(valor_total_homologado)s,
  %(data_atualizacao_global)s, %(dados)s, %(itens)s, %(resultados)s, %(arquivos)s,
  %(historico)s, %(atas)s, %(detalhado_em)s, now())
ON CONFLICT (numero_controle_pncp, data_publicacao) DO UPDATE SET
  situacao_id = EXCLUDED.situacao_id, objeto = EXCLUDED.objeto,
  modo_disputa_id = EXCLUDED.modo_disputa_id,
  valor_total_estimado = EXCLUDED.valor_total_estimado,
  valor_total_homologado = EXCLUDED.valor_total_homologado,
  data_atualizacao_global = EXCLUDED.data_atualizacao_global, dados = EXCLUDED.dados,
  itens = COALESCE(EXCLUDED.itens, compra.itens),
  resultados = COALESCE(EXCLUDED.resultados, compra.resultados),
  arquivos = COALESCE(EXCLUDED.arquivos, compra.arquivos),
  historico = COALESCE(EXCLUDED.historico, compra.historico),
  atas = COALESCE(EXCLUDED.atas, compra.atas),
  detalhado_em = COALESCE(EXCLUDED.detalhado_em, compra.detalhado_em),
  coletado_em = now()
"""

SQL_CONTRATO = """
INSERT INTO contrato (numero_controle_pncp, data_publicacao, numero_controle_pncp_compra,
  cnpj_orgao, ni_fornecedor, nome_fornecedor, objeto, valor_global, data_assinatura,
  data_vigencia_inicio, data_vigencia_fim, data_atualizacao_global, dados, coletado_em)
VALUES (%(numero_controle_pncp)s, %(data_publicacao)s, %(numero_controle_pncp_compra)s,
  %(cnpj_orgao)s, %(ni_fornecedor)s, %(nome_fornecedor)s, %(objeto)s, %(valor_global)s,
  %(data_assinatura)s, %(data_vigencia_inicio)s, %(data_vigencia_fim)s,
  %(data_atualizacao_global)s, %(dados)s, now())
ON CONFLICT (numero_controle_pncp, data_publicacao) DO UPDATE SET
  objeto = EXCLUDED.objeto, valor_global = EXCLUDED.valor_global,
  data_vigencia_fim = EXCLUDED.data_vigencia_fim,
  data_atualizacao_global = EXCLUDED.data_atualizacao_global, dados = EXCLUDED.dados,
  coletado_em = now()
"""


def linha_compra(c, det=None):
    from psycopg2.extras import Json
    det = det or {}
    uo = c.get("unidadeOrgao") or {}
    return {
        "numero_controle_pncp": c["numeroControlePNCP"],
        "data_publicacao": ts(c.get("dataPublicacaoPncp")),
        "cnpj_orgao": (c.get("orgaoEntidade") or {}).get("cnpj"),
        "ano_compra": c.get("anoCompra"), "sequencial_compra": c.get("sequencialCompra"),
        "modalidade_id": c.get("modalidadeId"), "modo_disputa_id": c.get("modoDisputaId"),
        "situacao_id": c.get("situacaoCompraId"), "objeto": c.get("objetoCompra"),
        "uf": uo.get("ufSigla"), "municipio": uo.get("municipioNome"),
        "valor_total_estimado": c.get("valorTotalEstimado"),
        "valor_total_homologado": c.get("valorTotalHomologado"),
        "data_atualizacao_global": ts(c.get("dataAtualizacaoGlobal")),
        "dados": Json(c),
        **{k: (Json(det[k]) if k in det else None)
           for k in ("itens", "resultados", "arquivos", "historico", "atas")},
        "detalhado_em": datetime.now() if det else None,
    }


def linha_contrato(c):
    from psycopg2.extras import Json
    return {
        "numero_controle_pncp": c["numeroControlePNCP"],
        "data_publicacao": ts(c.get("dataPublicacaoPncp")),
        "numero_controle_pncp_compra": c.get("numeroControlePncpCompra"),
        "cnpj_orgao": (c.get("orgaoEntidade") or {}).get("cnpj"),
        "ni_fornecedor": c.get("niFornecedor"),
        "nome_fornecedor": c.get("nomeRazaoSocialFornecedor"),
        "objeto": c.get("objetoContrato"), "valor_global": c.get("valorGlobal"),
        "data_assinatura": c.get("dataAssinatura"),
        "data_vigencia_inicio": c.get("dataVigenciaInicio"),
        "data_vigencia_fim": c.get("dataVigenciaFim"),
        "data_atualizacao_global": ts(c.get("dataAtualizacaoGlobal")),
        "dados": Json(c),
    }


def precisa_detalhar(db, compras):
    """Detalha so compras novas ou com dataAtualizacaoGlobal diferente da gravada."""
    ids = [c["numeroControlePNCP"] for c in compras]
    salvo = dict(db.consultar("""SELECT numero_controle_pncp, data_atualizacao_global FROM compra
                                 WHERE numero_controle_pncp = ANY(%s) AND detalhado_em IS NOT NULL""", (ids,)))
    return [c for c in compras
            if c["numeroControlePNCP"] not in salvo
            or salvo[c["numeroControlePNCP"]] != ts(c.get("dataAtualizacaoGlobal"))]


def _det(c):
    if time.monotonic() > _DETALHE_ATE[0]:
        return c["numeroControlePNCP"], None
    try:
        return c["numeroControlePNCP"], detalhar(
            c["orgaoEntidade"]["cnpj"], c["anoCompra"], c["sequencialCompra"])
    except Exception as e:  # um detalhe com erro nao derruba o lote; volta na proxima execucao
        log.error("detalhe %s: %s", c["numeroControlePNCP"], e)
        return c["numeroControlePNCP"], None


def gravar_compras(db, origem, detalhar=None):
    detalhar = DETALHAR if detalhar is None else detalhar
    total = detalhadas = 0
    lote = []

    def descarregar():
        nonlocal total, detalhadas
        if not lote:
            return
        unicos = list({c["numeroControlePNCP"]: c for c in lote}.values())
        alvo = precisa_detalhar(db, unicos) if detalhar else []
        with ThreadPoolExecutor(WORKERS) as ex:   # HTTP fora de qualquer transacao
            detalhes = dict(ex.map(_det, alvo))
        db.gravar([(SQL_COMPRA, linha_compra(c, detalhes.get(c["numeroControlePNCP"])))
                   for c in unicos])
        total += len(unicos)
        detalhadas += sum(1 for d in detalhes.values() if d)
        log.info("compras gravadas: %d (detalhadas: %d)", total, detalhadas)
        lote.clear()

    for c in origem:
        if dentro_retencao(ts(c.get("dataPublicacaoPncp"))):
            lote.append(c)
        if len(lote) >= 200:
            descarregar()
    descarregar()
    return total


def gravar_contratos(db, origem, checar_api=True):
    """Grava so contratos cuja compra e de modalidade aceita (consulta o banco e, se
    a compra nao estiver la, o detalhe da compra na API, com cache)."""
    cache = {}
    total = 0
    lote = []

    def compra_ok(ncp):
        try:
            cnpj, ano, seq = partes_id(ncp)
            c = compra_por_id(cnpj, ano, seq)  # na base /api/pncp este caminho da 301
            return ncp, bool(c) and aceita(c)
        except Exception as e:
            log.error("compra do contrato %s: %s", ncp, e)
            return ncp, None  # erro: nao cacheia, tenta de novo se aparecer outra vez

    def descarregar():
        nonlocal total
        if not lote:
            return
        ncps = list({c.get("numeroControlePncpCompra") for c in lote} - {None} - set(cache))
        if ncps:
            for (n,) in db.consultar("SELECT DISTINCT numero_controle_pncp FROM compra "
                                     "WHERE numero_controle_pncp = ANY(%s)", (ncps,)):
                cache[n] = True
            faltam = [n for n in ncps if n not in cache] if checar_api else []
            with ThreadPoolExecutor(WORKERS) as ex:
                for n, ok in ex.map(compra_ok, faltam):
                    if ok is not None:
                        cache[n] = ok
        aceitos = [c for c in lote if cache.get(c.get("numeroControlePncpCompra"))]
        db.gravar([(SQL_CONTRATO, linha_contrato(c)) for c in aceitos])
        total += len(aceitos)
        log.info("contratos gravados: %d", total)
        lote.clear()

    for c in origem:
        if dentro_retencao(ts(c.get("dataPublicacaoPncp"))):
            lote.append(c)
        if len(lote) >= 500:
            descarregar()
    descarregar()
    return total


def estado(db, chave, valor=None):
    if valor is None:
        r = db.consultar("SELECT valor FROM coletor_estado WHERE chave = %s", (chave,))
        return r[0][0] if r else None
    db.gravar([("""INSERT INTO coletor_estado (chave, valor) VALUES (%s, %s)
                   ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor, atualizado_em = now()""",
                (chave, valor))])


# ---------------------------------------------------------------- modos
def modo_incremental():
    conn = conectar()
    hoje = date.today()
    ultima = estado(conn, "ultima_data_incremental")
    # API trabalha por dia: reprocessa desde o dia da ultima execucao (upsert e idempotente)
    inicio = date.fromisoformat(ultima) if ultima else hoje - timedelta(days=1)
    log.info("incremental de %s ate %s", inicio, hoje)
    falhou = False
    for nome, passo in (("publicacao", lambda: gravar_compras(conn, contratacoes("publicacao", inicio, hoje))),
                        ("atualizacao", lambda: gravar_compras(conn, contratacoes("atualizacao", inicio, hoje))),
                        ("contratos", lambda: gravar_contratos(conn, contratos(inicio, hoje)))):
        try:
            passo()
        except RuntimeError as e:  # API indisponivel: a proxima execucao refaz desde o mesmo dia
            falhou = True
            log.error("incremental %s interrompido: %s", nome, e)
    if not falhou:
        estado(conn, "ultima_data_incremental", hoje.isoformat())
    manutencao(conn)
    if not falhou:
        continuar_historico(conn, HISTORICO_MINUTOS_INCREMENTAL)
    sinalizar_pendencia(conn)
    conn.close()
    if falhou:
        sys.exit(1)


def manutencao(conn):
    """Rede de seguranca do pg_cron: em bancos que desligam ociosos (Neon), o job das 03:00
    pode nao disparar. Rodar aqui garante particoes futuras e a retencao de 12 meses."""
    try:
        conn.executar(lambda cur: cur.execute("CALL partman.run_maintenance_proc()"), autocommit=True)
        log.info("manutencao pg_partman OK")
    except Exception as e:
        log.warning("manutencao pg_partman falhou: %s", e)


def modo_historico(dias):
    """Marca a carga dos ultimos <dias> e comeca a executa-la. Retomavel: o progresso e
    salvo dia a dia, e cada execucao do incremental continua de onde parou."""
    db = conectar()
    hoje = date.today()
    inicio = hoje - timedelta(days=dias)
    atual = estado(db, "historico_inicio")
    if not atual or date.fromisoformat(atual) > inicio:
        estado(db, "historico_inicio", inicio.isoformat())
    if not estado(db, "historico_fim"):
        estado(db, "historico_fim", hoje.isoformat())
    if not estado(db, "ultima_data_incremental"):
        estado(db, "ultima_data_incremental", hoje.isoformat())
    continuar_historico(db, HISTORICO_MINUTOS)
    manutencao(db)
    sinalizar_pendencia(db)
    db.close()


def limites_historico(db):
    """(proximo dia a carregar, piso, fim) ou None se nao ha carga historica marcada."""
    ini, fim = estado(db, "historico_inicio"), estado(db, "historico_fim")
    if not ini or not fim:
        return None
    # piso: inicio pedido, mas nunca um dia que ja saiu da janela de retencao
    piso = max(date.fromisoformat(ini), date.today() - timedelta(days=RETENCAO_DIAS - 1))
    antigo = estado(db, "historico_concluido_ate")  # bloco antigo ja feito (carga anterior)
    if antigo:
        piso = max(piso, date.fromisoformat(antigo) + timedelta(days=1))
    desde = estado(db, "historico_concluido_desde")
    dia = date.fromisoformat(desde) - timedelta(days=1) if desde else date.fromisoformat(fim)
    return dia, piso, date.fromisoformat(fim)


def sinalizar_pendencia(db):
    """No GitHub Actions, avisa o workflow se ainda ha dias da carga historica: o proximo
    passo do workflow dispara outra execucao (o cron do GitHub atrasa ou pula)."""
    saida = os.environ.get("GITHUB_OUTPUT")
    if not saida:
        return
    try:
        lim = limites_historico(db)
        pendente = bool(lim) and lim[0] >= lim[1]
    except Exception as e:
        log.warning("nao consegui verificar a carga historica: %s", e)
        pendente = False
    with open(saida, "a", encoding="utf-8") as f:
        f.write(f"historico_pendente={'true' if pendente else 'false'}\n")
    log.info("carga historica pendente: %s", pendente)


def continuar_historico(db, minutos):
    """Avanca a carga historica pendente de HOJE PARA TRAS, um dia por vez, ate o limite de
    tempo: os dados mais recentes chegam primeiro e nao se gasta tempo com dias que estao
    perto de sair pela retencao. O progresso fica em historico_concluido_desde (o dia mais
    antigo ja carregado nessa direcao)."""
    lim = limites_historico(db)
    if not lim:
        return
    dia, piso, fim = lim
    if dia < piso:
        log.info("historico concluido (%s ate %s)", piso, fim)
        return
    # nunca passa do tempo total da execucao (com 10 min de folga para fechar)
    restante = EXECUCAO_MINUTOS - (time.monotonic() - INICIO) / 60 - 10
    minutos = max(0, min(minutos, int(restante)))
    limite = time.monotonic() + minutos * 60
    log.info("historico: continuando em %s, de tras para frente ate %s (limite %d min)", dia, piso, minutos)
    falhas = 0
    while dia >= piso and time.monotonic() < limite:
        try:
            gravar_compras(db, contratacoes("publicacao", dia, dia), detalhar=HISTORICO_DETALHAR)
            # contratos da carga antiga: so os de compras ja gravadas (sem consulta extra a API)
            gravar_contratos(db, contratos(dia, dia), checar_api=False)
        except RuntimeError as e:
            falhas += 1
            if falhas >= 6:
                log.error("historico: dia %s falhou %d vezes (%s); fica para a proxima execucao",
                          dia, falhas, e)
                break
            log.warning("historico: dia %s interrompido (%s); pausa de 2 min e nova tentativa (%d/6)",
                        dia, e, falhas)
            time.sleep(120)
            continue
        falhas = 0
        estado(db, "historico_concluido_desde", dia.isoformat())
        log.info("historico: dia %s concluido", dia)
        dia -= timedelta(days=1)
    restante = (dia - piso).days + 1
    log.info("historico: %s", "concluido" if restante <= 0 else f"faltam {restante} dias")


def modo_manual(numero_controle):
    cnpj, ano, seq = partes_id(numero_controle)
    c = compra_por_id(cnpj, ano, seq)
    if not c:
        sys.exit(f"Compra nao encontrada: {numero_controle}")
    if not aceita(c):
        log.warning("Modalidade %s / modo de disputa %s fora do filtro; gravando mesmo assim (modo manual)",
                    c.get("modalidadeNome"), c.get("modoDisputaNome"))
    det = detalhar(cnpj, ano, seq)
    conn = conectar()
    conn.gravar([(SQL_COMPRA, linha_compra(c, det))])
    conn.close()
    log.info("compra %s gravada com detalhes", numero_controle)


def modo_dry(dias=1):
    fim = date.today()
    inicio = fim - timedelta(days=dias)
    log.info("DRY-RUN (sem banco) de %s ate %s", inicio, fim)
    tot = {}
    amostra = None
    for endpoint in ("publicacao", "atualizacao"):
        tot[endpoint] = 0
        for mod, nome in MODALIDADES.items():
            d = http_get(CONSULTA + f"/contratacoes/{endpoint}",
                         {"dataInicial": ymd(inicio), "dataFinal": ymd(fim),
                          "codigoModalidadeContratacao": mod, "pagina": 1,
                          "tamanhoPagina": PAG_CONTRATACOES})
            n = (d or {}).get("totalRegistros", 0)
            extra = ""
            if mod == DISPENSA and d and d.get("data"):
                pag = d["data"]
                com = sum(1 for c in pag if aceita(c))
                extra = f" (na 1a pagina: {com} de {len(pag)} com disputa; so essas sao gravadas)"
            log.info("/contratacoes/%s modalidade %2d %-26s total=%d%s", endpoint, mod, nome, n, extra)
            tot[endpoint] += n
            if amostra is None and d and d.get("data"):
                amostra = next((c for c in d["data"] if aceita(c)), None)
    d = http_get(CONSULTA + "/contratos", {"dataInicial": ymd(inicio), "dataFinal": ymd(fim),
                                           "pagina": 1, "tamanhoPagina": 10})
    tot["contratos"] = (d or {}).get("totalRegistros", 0)
    log.info("/contratos (todas as modalidades, antes do filtro) total=%d", tot["contratos"])
    if amostra:
        ncp = amostra["numeroControlePNCP"]
        cnpj, ano, seq = partes_id(ncp)
        c = compra_por_id(cnpj, ano, seq)
        log.info("/orgaos/%s/compras/%d/%d -> %s", cnpj, ano, seq, "ok" if c else "vazio")
        det = detalhar(cnpj, ano, seq)
        for k, v in det.items():
            log.info("  sub-endpoint %-10s %d registros (compra %s)", k, len(v), ncp)
    log.info("RESUMO: publicacao=%d atualizacao=%d contratos=%d",
             tot["publicacao"], tot["atualizacao"], tot["contratos"])


def main(argv):
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    modo = argv[1] if len(argv) > 1 else "incremental"
    if modo == "incremental":
        modo_incremental()
    elif modo == "historico" and len(argv) > 2:
        modo_historico(int(argv[2]))
    elif modo == "manual" and len(argv) > 2:
        modo_manual(argv[2])
    elif modo == "dry":
        modo_dry(int(argv[2]) if len(argv) > 2 else 1)
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv)
