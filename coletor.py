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
DETALHAR = os.getenv("DETALHAR", "1") == "1"

logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("coletor")


# ---------------------------------------------------------------- HTTP
def http_get(url, params=None):
    """GET com backoff exponencial em 429/5xx/timeout. Devolve JSON, ou None em 204/404."""
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "User-Agent": "coletor-pncp/1.0"})
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                corpo = r.read()
                return json.loads(corpo) if corpo else None
        except urllib.error.HTTPError as e:
            if e.code in (204, 404):
                return None
            if e.code == 429 or e.code >= 500:
                espera = int(e.headers.get("Retry-After") or 0) or 2 ** tentativa
                log.warning("HTTP %s em %s (tentativa %d/%d), aguardando %ss",
                            e.code, url, tentativa, MAX_TENTATIVAS, espera)
                time.sleep(espera)
                continue
            raise RuntimeError(f"HTTP {e.code} em {url}: {e.read()[:300]!r}") from e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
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
    pagina = 1
    while True:
        d = http_get(CONSULTA + path, {**params, "pagina": pagina, "tamanhoPagina": tamanho})
        if not d or d.get("empty") or not d.get("data"):
            return
        yield from d["data"]
        if not d.get("paginasRestantes"):
            return
        pagina += 1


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
def conectar():
    import psycopg2  # import tardio: o modo dry roda sem psycopg2
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL nao definida")
    conn = psycopg2.connect(url)  # sslmode=require na propria URL e aceito
    conn.autocommit = False
    with conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS coletor_estado (
                         chave text PRIMARY KEY, valor text, atualizado_em timestamptz DEFAULT now())""")
    conn.commit()
    return conn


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


def precisa_detalhar(cur, compras):
    """Detalha so compras novas ou com dataAtualizacaoGlobal diferente da gravada."""
    ids = [c["numeroControlePNCP"] for c in compras]
    cur.execute("""SELECT numero_controle_pncp, data_atualizacao_global FROM compra
                   WHERE numero_controle_pncp = ANY(%s) AND detalhado_em IS NOT NULL""", (ids,))
    salvo = dict(cur.fetchall())
    return [c for c in compras
            if c["numeroControlePNCP"] not in salvo
            or salvo[c["numeroControlePNCP"]] != ts(c.get("dataAtualizacaoGlobal"))]


def gravar_compras(conn, origem):
    total = detalhadas = 0
    lote = []

    def descarregar():
        nonlocal total, detalhadas
        if not lote:
            return
        unicos = {c["numeroControlePNCP"]: c for c in lote}.values()
        with conn.cursor() as cur:
            alvo = precisa_detalhar(cur, list(unicos)) if DETALHAR else []
            alvo_ids = {c["numeroControlePNCP"] for c in alvo}

            def det(c):
                try:
                    return c["numeroControlePNCP"], detalhar(
                        c["orgaoEntidade"]["cnpj"], c["anoCompra"], c["sequencialCompra"])
                except Exception as e:  # um detalhe com erro nao derruba o lote
                    log.error("detalhe %s: %s", c["numeroControlePNCP"], e)
                    return c["numeroControlePNCP"], None

            with ThreadPoolExecutor(WORKERS) as ex:
                detalhes = dict(ex.map(det, alvo))
            for c in unicos:
                d = detalhes.get(c["numeroControlePNCP"]) if c["numeroControlePNCP"] in alvo_ids else None
                cur.execute(SQL_COMPRA, linha_compra(c, d))
                detalhadas += 1 if d else 0
        conn.commit()
        total += len(unicos)
        log.info("compras gravadas: %d (detalhadas: %d)", total, detalhadas)
        lote.clear()

    for c in origem:
        if dentro_retencao(ts(c.get("dataPublicacaoPncp"))):
            lote.append(c)
        if len(lote) >= 200:
            descarregar()
    descarregar()
    return total


def gravar_contratos(conn, origem):
    """Grava so contratos cuja compra e de modalidade aceita (consulta o banco e, se
    a compra nao estiver la, o detalhe da compra na API, com cache)."""
    cache = {}
    total = 0
    lote = []

    def compra_ok(ncp):
        if ncp in cache:
            return cache[ncp]
        try:
            cnpj, ano, seq = partes_id(ncp)
            c = http_get(f"{PNCP}/orgaos/{cnpj}/compras/{ano}/{seq}")
            ok = bool(c) and aceita(c)
        except Exception as e:
            log.error("compra do contrato %s: %s", ncp, e)
            ok = False
        cache[ncp] = ok
        return ok

    def descarregar():
        nonlocal total
        if not lote:
            return
        with conn.cursor() as cur:
            ncps = list({c.get("numeroControlePncpCompra") for c in lote} - {None} - set(cache))
            if ncps:
                cur.execute("SELECT DISTINCT numero_controle_pncp FROM compra WHERE numero_controle_pncp = ANY(%s)", (ncps,))
                for (n,) in cur.fetchall():
                    cache[n] = True
                faltam = [n for n in ncps if n not in cache]
                with ThreadPoolExecutor(WORKERS) as ex:
                    list(ex.map(compra_ok, faltam))
            for c in lote:
                ncp = c.get("numeroControlePncpCompra")
                if ncp and cache.get(ncp):
                    cur.execute(SQL_CONTRATO, linha_contrato(c))
                    total += 1
        conn.commit()
        log.info("contratos gravados: %d", total)
        lote.clear()

    for c in origem:
        if dentro_retencao(ts(c.get("dataPublicacaoPncp"))):
            lote.append(c)
        if len(lote) >= 500:
            descarregar()
    descarregar()
    return total


def estado(conn, chave, valor=None):
    with conn.cursor() as cur:
        if valor is None:
            cur.execute("SELECT valor FROM coletor_estado WHERE chave = %s", (chave,))
            r = cur.fetchone()
            return r[0] if r else None
        cur.execute("""INSERT INTO coletor_estado (chave, valor) VALUES (%s, %s)
                       ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor, atualizado_em = now()""",
                    (chave, valor))
    conn.commit()


# ---------------------------------------------------------------- modos
def modo_incremental():
    conn = conectar()
    hoje = date.today()
    ultima = estado(conn, "ultima_data_incremental")
    # API trabalha por dia: reprocessa desde o dia da ultima execucao (upsert e idempotente)
    inicio = date.fromisoformat(ultima) if ultima else hoje - timedelta(days=1)
    log.info("incremental de %s ate %s", inicio, hoje)
    gravar_compras(conn, contratacoes("publicacao", inicio, hoje))
    gravar_compras(conn, contratacoes("atualizacao", inicio, hoje))
    gravar_contratos(conn, contratos(inicio, hoje))
    estado(conn, "ultima_data_incremental", hoje.isoformat())
    conn.close()


def modo_historico(dias):
    conn = conectar()
    fim = date.today()
    inicio = fim - timedelta(days=dias)
    log.info("historico de %s ate %s", inicio, fim)
    gravar_compras(conn, contratacoes("publicacao", inicio, fim))
    gravar_contratos(conn, contratos(inicio, fim))
    if not estado(conn, "ultima_data_incremental"):
        estado(conn, "ultima_data_incremental", fim.isoformat())
    conn.close()


def modo_manual(numero_controle):
    cnpj, ano, seq = partes_id(numero_controle)
    c = compra_por_id(cnpj, ano, seq)
    if not c:
        sys.exit(f"Compra nao encontrada: {numero_controle}")
    if not aceita(c):
        log.warning("Modalidade %s / modo de disputa %s fora do filtro; gravando mesmo assim (modo manual)",
                    c.get("modalidadeNome"), c.get("modoDisputaNome"))
    conn = conectar()
    with conn.cursor() as cur:
        cur.execute(SQL_COMPRA, linha_compra(c, detalhar(cnpj, ano, seq)))
    conn.commit()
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
