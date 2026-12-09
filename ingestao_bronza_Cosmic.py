# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_ingestao · asteroides (NEOs), de qualquer fonte, da API até a Bronze
# MAGIC
# MAGIC **NASA Space Intelligence (`cosmic_lakehouse`) · catálogo `nasa_si`**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `fonte` (`cad` ou `neows`) · `ano` · `extrair` (`sim` ou `nao`) · `nasa_api_key` (opcional) |
# MAGIC | **Entra** | APIs públicas NASA/JPL (`cad.api` e NeoWs `/feed`) |
# MAGIC | **Sai** | `/Volumes/nasa_si/landing/raw/asteroides/<fonte>/ano=AAAA/mes=MM.json` e `nasa_si.bronze.<fonte>_raw` |
# MAGIC | **Memória** | `/Volumes/nasa_si/bronze/checkpoints/asteroides/<fonte>`: um checkpoint por fonte |
# MAGIC | **Regra** | **Um notebook de Bronze por tópico.** Nova fonte = nova entrada em `FONTES`, nunca um notebook copiado |
# MAGIC
# MAGIC O que muda de uma fonte para outra mora **só** no dicionário `FONTES`. O resto do código não sabe de onde o dado vem.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS nasa_si;
# MAGIC CREATE SCHEMA  IF NOT EXISTS nasa_si.bronze;
# MAGIC CREATE VOLUME  IF NOT EXISTS nasa_si.landing.raw;
# MAGIC CREATE VOLUME  IF NOT EXISTS nasa_si.bronze.checkpoints;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O contrato de cada fonte
# MAGIC Mesmo sendo fontes de objetos próximos da Terra (NEOs), o contrato e o formato de resposta diferem:
# MAGIC
# MAGIC | | CAD (`ssd-api.jpl.nasa.gov/cad.api`) | NeoWs (`api.nasa.gov/neo/rest/v1/feed`) |
# MAGIC |---|---|---|
# MAGIC | Chave de API | Não exige | Aceita `DEMO_KEY` ou chave via env/widget (nunca hardcoded) |
# MAGIC | Total informado | `count` (inteiro/string no topo do JSON) | `element_count` no topo do JSON |
# MAGIC | Estrutura dos itens | `fields` (lista de nomes) + `data` (lista de linhas) | `near_earth_objects` (dicionário por data -> lista de NEOs) |
# MAGIC | Janela recomendada | Por mês (`YYYY-MM-DD`) com `diameter=true` | Em janelas de até 7 dias (`start_date` / `end_date`) dentro de cada mês |

# COMMAND ----------

import calendar
import glob
import json
import os
import re
import time
from datetime import date, timedelta

import requests
from pyspark.sql import functions as F

HEADERS = {
    "User-Agent": "nasa-space-intelligence/0.1 (cosmic-lakehouse)"
}

FONTES = {
    "cad": {
        "url": "https://ssd-api.jpl.nasa.gov/cad.api",
        "janela_dias": 31,
    },
    "neows": {
        "url": "https://api.nasa.gov/neo/rest/v1/feed",
        "janela_dias": 7,
    },
}

# COMMAND ----------

# DBTITLE 1,Widgets & resolução da API key
def obter_nasa_api_key(scope: str = "nasa_si", key_name: str = "neows_api_key") -> str:
    try:
        secret_val = dbutils.secrets.get(scope=scope, key=key_name)
        if secret_val and secret_val.strip():
            return secret_val.strip()
    except Exception:
        pass

    return os.getenv("NASA_API_KEY", "").strip() or "DEMO_KEY"

try:
    dbutils.widgets.remove("nasa_api_key")
except Exception:
    pass

dbutils.widgets.dropdown("fonte", "cad", list(FONTES))
dbutils.widgets.text("ano", "2026")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

FONTE        = dbutils.widgets.get("fonte").strip().lower()
ANO          = int(dbutils.widgets.get("ano").strip())
EXTRAIR      = dbutils.widgets.get("extrair").strip().lower() == "sim"
NASA_API_KEY = obter_nasa_api_key()

if FONTE not in FONTES:
    raise ValueError(f"Fonte invalida: '{FONTE}'. Esperado: {list(FONTES.keys())}")

TOPICO  = "asteroides"
cfg     = FONTES[FONTE]
LANDING = f"/Volumes/nasa_si/landing/raw/{TOPICO}/{FONTE}"
CKPT    = f"/Volumes/nasa_si/bronze/checkpoints/{TOPICO}/{FONTE}"
TABELA  = f"nasa_si.bronze.{FONTE}_raw"

print(f"fonte={FONTE}  ano={ANO}  extrair={EXTRAIR}")
print(f"  {cfg['url']}\n  -> {LANDING}/ano={ANO}/\n  -> {TABELA}\n  ckpt {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Extração genérica: API → landing
# MAGIC Salva arquivos JSON por `ano=AAAA/mes=MM.json` com metadado de conferência (`api_count` e `extracted_count`).

# COMMAND ----------

def chamar_api(url: str, params: dict, tentativas: int = 5) -> dict:
    for i in range(tentativas):
        r = requests.get(url, params=params, headers=HEADERS, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            espera = 2 ** i
            print(f"  HTTP {r.status_code}, nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"Falha apos {tentativas} tentativas em {url}")

def _intervalos_do_mes(ano: int, mes: int, passo_dias: int) -> list[tuple[date, date]]:
    inicio_mes = date(ano, mes, 1)
    ultimo_dia = calendar.monthrange(ano, mes)[1]
    fim_mes = date(ano, mes, ultimo_dia)

    blocos = []
    atual = inicio_mes
    while atual <= fim_mes:
        bloco_fim = min(atual + timedelta(days=passo_dias - 1), fim_mes)
        blocos.append((atual, bloco_fim))
        atual = bloco_fim + timedelta(days=1)
    return blocos

def descobrir_intervalo_incremental(
    landing: str,
    tabela: str,
    ano: int,
    reprocessar_ultimo_mes: bool = False,
) -> tuple[int, int]:
    hoje = date.today()
    mes_fim = hoje.month if ano == hoje.year else (0 if ano > hoje.year else 12)
    if mes_fim == 0:
        return 1, 0

    meses_existentes = set()

    arquivos = glob.glob(f"{landing}/ano={ano}/mes=*.json")
    for arq in arquivos:
        m = re.search(r"mes=([0-9]{2})\.json$", arq)
        if m and os.path.getsize(arq) > 0:
            meses_existentes.add(int(m.group(1)))

    if spark.catalog.tableExists(tabela):
        rows = (
            spark.table(tabela)
            .filter(F.col("ano") == ano)
            .select(F.regexp_extract("_source_file", r"mes=([0-9]+)", 1).alias("mes"))
            .distinct()
            .collect()
        )
        for r in rows:
            if r.mes and r.mes.isdigit():
                meses_existentes.add(int(r.mes))

    if not meses_existentes:
        return 1, mes_fim

    ultimo_mes = max(meses_existentes)
    mes_inicio = ultimo_mes if reprocessar_ultimo_mes else (ultimo_mes + 1)
    return mes_inicio, mes_fim

def extrair_mes_cad(cfg: dict, ano: int, mes: int) -> tuple[dict, int]:
    ultimo_dia = calendar.monthrange(ano, mes)[1]
    dt_ini = f"{ano}-{mes:02d}-01"
    dt_fim = f"{ano}-{mes:02d}-{ultimo_dia:02d}"

    raw = chamar_api(cfg["url"], {
        "date-min": dt_ini,
        "date-max": dt_fim,
        "diameter": "true",
    })
    api_count = int(raw.get("count", 0))
    fields = raw.get("fields", [])
    rows = raw.get("data", [])
    registros = [dict(zip(fields, row)) for row in rows]

    if len(registros) != api_count:
        raise ValueError(f"CAD {dt_ini}..{dt_fim}: API informou {api_count}, vieram {len(registros)}")

    payload = {
        "fonte": "cad",
        "ano": ano,
        "mes": mes,
        "api_count": api_count,
        "extracted_count": len(registros),
        "records": registros,
    }
    return payload, len(registros)

def extrair_mes_neows(cfg: dict, ano: int, mes: int, api_key: str) -> tuple[dict, int]:
    blocos = _intervalos_do_mes(ano, mes, cfg["janela_dias"])
    api_count_total = 0
    registros = []

    for dt_ini, dt_fim in blocos:
        raw = chamar_api(cfg["url"], {
            "start_date": dt_ini.isoformat(),
            "end_date": dt_fim.isoformat(),
            "api_key": api_key,
        })
        bloco_api_count = int(raw.get("element_count", 0))
        neo_by_date = raw.get("near_earth_objects", {}) or {}
        bloco_itens = []
        for dt_key, objs in neo_by_date.items():
            for obj in objs:
                item = dict(obj)
                item["close_approach_date_bucket"] = dt_key
                bloco_itens.append(item)

        if len(bloco_itens) != bloco_api_count:
            raise ValueError(
                f"NeoWs {dt_ini}..{dt_fim}: element_count={bloco_api_count}, vieram {len(bloco_itens)}"
            )

        api_count_total += bloco_api_count
        registros.extend(bloco_itens)
        time.sleep(0.5)

    payload = {
        "fonte": "neows",
        "ano": ano,
        "mes": mes,
        "api_count": api_count_total,
        "extracted_count": len(registros),
        "records": registros,
    }
    return payload, len(registros)

def extrair_mes(fonte: str, cfg: dict, ano: int, mes: int, api_key: str) -> int:
    if fonte == "cad":
        payload, total_mes = extrair_mes_cad(cfg, ano, mes)
    elif fonte == "neows":
        payload, total_mes = extrair_mes_neows(cfg, ano, mes, api_key)
    else:
        raise ValueError(f"Fonte nao suportada: {fonte}")

    destino = f"{LANDING}/ano={ano}/mes={mes:02d}.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
    return total_mes

def extrair_incremental(fonte: str, cfg: dict, ano: int, api_key: str, landing: str, tabela: str):
    mes_ini, mes_fim = descobrir_intervalo_incremental(
        landing=landing,
        tabela=tabela,
        ano=ano,
        reprocessar_ultimo_mes=False,
    )

    if mes_ini > mes_fim:
        print(f"✓ {fonte} ({ano}): já atualizado até o mês {mes_fim:02d}. Nenhum mês novo para extrair.")
        return

    print(f"Extraindo {fonte} ({ano}) incrementalmente: meses {mes_ini:02d} até {mes_fim:02d}")
    falhas, total = [], 0
    for mes in range(mes_ini, mes_fim + 1):
        try:
            n = extrair_mes(fonte, cfg, ano, mes, api_key)
            total += n
            print(f"✓ {ano}-{mes:02d}  {n:>6,}".replace(",", "."))
        except Exception as erro:
            falhas.append((f"{ano}-{mes:02d}", str(erro)))
            print(f"✗ {ano}-{mes:02d}  {erro}")
        time.sleep(1)

    print(f"total incremental  {total:,} registros".replace(",", "."))
    if falhas:
        raise Exception(f"{len(falhas)} mes(es) falharam: {falhas}")

# COMMAND ----------

if EXTRAIR:
    extrair_incremental(FONTE, cfg, ANO, NASA_API_KEY, LANDING, TABELA)
else:
    print("extrair=nao: usando o que já está na landing (plano B)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Carga genérica: landing → Bronze (Auto Loader)
# MAGIC Um checkpoint por fonte (`/Volumes/nasa_si/bronze/checkpoints/asteroides/<fonte>`).

# COMMAND ----------

def carregar_bronze(landing: str, tabela: str, ckpt: str) -> int:
    antes = spark.table(tabela).count() if spark.catalog.tableExists(tabela) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .option("cloudFiles.partitionColumns", "ano")
            .load(landing + "/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .toTable(tabela)
    ).awaitTermination()

    r = (
        spark.table(tabela)
        .agg(
            F.count("*").alias("arquivos_lotes"),
            F.sum(F.coalesce(F.size("records"), F.lit(0))).alias("registros"),
        )
        .first()
    )
    print(tabela)
    print(f"  nesta execução: {r.arquivos_lotes - antes} lote(s)")
    print(f"  total na tabela:{r.arquivos_lotes} lote(s)")
    print(f"  registros:      {r.registros:,}".replace(",", "."))
    return r.arquivos_lotes - antes


carregar_bronze(LANDING, TABELA, CKPT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferências

# COMMAND ----------

display(spark.sql(f"""
    SELECT regexp_extract(_source_file, 'mes=([0-9]+)', 1) AS mes,
           api_count                                         AS diz_a_api,
           extracted_count                                   AS extraido,
           size(records)                                     AS na_bronze,
           (api_count = size(records))                       AS bate
    FROM {TABELA}
    ORDER BY mes
"""))

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {TABELA}")
    .select(
        "version",
        "timestamp",
        "operation",
        F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas"),
    )
)