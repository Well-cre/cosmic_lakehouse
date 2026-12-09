# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,04_gold · Silver → Gold (nasa_si)
# MAGIC %md
# MAGIC # 04_gold · Silver → tabelas analíticas (NASA Space Intelligence, `nasa_si`)
# MAGIC
# MAGIC **Entra:** `nasa_si.silver.aproximacoes_asteroides` (CAD e NeoWs)
# MAGIC **Sai:** `nasa_si.gold.aproximacoes_por_mes_fonte` e `nasa_si.gold.objetos_maior_proximidade`
# MAGIC **Regra:** `CREATE OR REPLACE TABLE` com `COMMENT` e conferência contra a Silver

# COMMAND ----------

# DBTITLE 1,Setup · catálogo e schema gold
spark.sql("CREATE CATALOG IF NOT EXISTS nasa_si")
spark.sql("CREATE SCHEMA IF NOT EXISTS nasa_si.gold")

# COMMAND ----------

# DBTITLE 1,Tabela 1 · aproximações por mês e fonte
spark.sql("""
CREATE OR REPLACE TABLE nasa_si.gold.aproximacoes_por_mes_fonte
COMMENT 'Serie mensal por fonte (CAD e NeoWs) com total de aproximacoes, menor distancia em km e velocidade relativa media em km/s. Origem: nasa_si.silver.aproximacoes_asteroides.'
AS
SELECT
  CAST(date_trunc('MONTH', aproximacao_em) AS DATE) AS mes,
  fonte,
  count(*)                                           AS total_aproximacoes,
  round(min(distancia_min_km), 2)                    AS menor_distancia_km,
  round(avg(distancia_min_km), 2)                    AS distancia_media_km,
  round(avg(velocidade_rel_km_s), 2)                 AS velocidade_media_km_s,
  count_if(potencialmente_perigoso = true)           AS aproximacoes_pha
FROM nasa_si.silver.aproximacoes_asteroides
WHERE aproximacao_em IS NOT NULL
GROUP BY ALL
ORDER BY mes, fonte
""")

display(spark.sql("SELECT * FROM nasa_si.gold.aproximacoes_por_mes_fonte ORDER BY mes, fonte"))

# COMMAND ----------

# DBTITLE 1,Tabela 2 · objetos de maior proximidade
spark.sql("""
CREATE OR REPLACE TABLE nasa_si.gold.objetos_maior_proximidade
COMMENT 'Ranking de aproximacoes mais proximas da Terra por fonte e objeto, com distancia minima (km e AU), velocidade relativa e flag PHA. Origem: nasa_si.silver.aproximacoes_asteroides.'
AS
SELECT
  fonte,
  designacao_objeto,
  aproximacao_em,
  round(distancia_min_km, 2)                         AS distancia_min_km,
  round(distancia_min_au, 6)                         AS distancia_min_au,
  round(velocidade_rel_km_s, 2)                      AS velocidade_rel_km_s,
  diametro_estimado_km,
  potencialmente_perigoso,
  id_evento
FROM nasa_si.silver.aproximacoes_asteroides
WHERE distancia_min_km IS NOT NULL
ORDER BY distancia_min_km ASC
LIMIT 200
""")

display(spark.sql("SELECT * FROM nasa_si.gold.objetos_maior_proximidade ORDER BY distancia_min_km ASC LIMIT 20"))

# COMMAND ----------

# DBTITLE 1,Tabela 3 · objetos potencialmente perigosos (PHA)
spark.sql("""
CREATE OR REPLACE TABLE nasa_si.gold.objetos_perigosos_pha
COMMENT 'Aproximacoes de objetos potencialmente perigosos (PHA) por fonte e mes, com distancia, velocidade e diametro estimado. Origem: nasa_si.silver.aproximacoes_asteroides.'
AS
SELECT
  CAST(date_trunc('MONTH', aproximacao_em) AS DATE) AS mes,
  fonte,
  designacao_objeto,
  aproximacao_em,
  round(distancia_min_km, 2)                    AS distancia_min_km,
  round(distancia_min_au, 6)                     AS distancia_min_au,
  round(velocidade_rel_km_s, 2)                 AS velocidade_rel_km_s,
  diametro_estimado_km
FROM nasa_si.silver.aproximacoes_asteroides
WHERE potencialmente_perigoso = true
  AND aproximacao_em IS NOT NULL
ORDER BY mes, fonte, distancia_min_km ASC
""")

display(spark.sql("""
SELECT mes,
       fonte,
       count(*)                                        AS aproximacoes_pha,
       round(min(distancia_min_km), 2)                 AS menor_distancia_km,
       round(max(diametro_estimado_km), 4)             AS maior_diametro_km
FROM nasa_si.gold.objetos_perigosos_pha
GROUP BY ALL
ORDER BY mes, fonte
"""))

# COMMAND ----------

# DBTITLE 1,Tabela 4 · asteroides famosos: última e próxima
# Tabela 4: Asteroides famosos - quando foi a ultima vez que passaram perto e quando voltarao
# Fonte: JPL CAD API, consulta por designacao (2000-2100, ate 0.25 au); nao usa a Silver
import requests
import time
import logging
from datetime import datetime, timezone
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType

AU_KM = 149_597_870.7

FAMOSOS = {
    "433":    "Eros",
    "1566":   "Icarus",
    "1862":   "Apollo",
    "3200":   "Phaethon",
    "3122":   "Florence",
    "4179":   "Toutatis",
    "25143":  "Itokawa",
    "162173": "Ryugu",
    "101955": "Bennu",
    "99942":  "Apophis",
}

agora = datetime.now(timezone.utc).replace(tzinfo=None)
logger = logging.getLogger("nasa_si.gold.famosos")

linhas_famosas = []
primeira_requisicao = True
for des, nome in FAMOSOS.items():
    j = None
    for tentativa in range(2):
        if not primeira_requisicao:
            time.sleep(0.25)
        primeira_requisicao = False
        try:
            r = requests.get(
                "https://ssd-api.jpl.nasa.gov/cad.api",
                params={"des": des, "date-min": "2000-01-01", "date-max": "2100-01-01", "dist-max": "0.25"},
                headers={"User-Agent": "nasa-space-intelligence/0.1 (cosmic-lakehouse)"},
                timeout=60,
            )
            r.raise_for_status()
            j = r.json()
            break
        except requests.RequestException as exc:
            if tentativa == 0:
                logger.warning("Falha ao consultar JPL CAD API para %s (%s); tentando novamente.", des, exc)
            else:
                logger.warning("Falha definitiva ao consultar JPL CAD API para %s apos retry: %s", des, exc)

    ultima, proxima = None, None
    if j is not None:
        try:
            idx = {c: i for i, c in enumerate(j["fields"])}
            passadas, futuras = [], []
            for linha in j.get("data") or []:
                dt = datetime.strptime(linha[idx["cd"]], "%Y-%b-%d %H:%M")
                dist_km = float(linha[idx["dist"]]) * AU_KM
                vel_km_s = float(linha[idx["v_rel"]])
                (futuras if dt > agora else passadas).append((dt, dist_km, vel_km_s))
            ultima = max(passadas, default=None)
            proxima = min(futuras, default=None)
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning("Resposta invalida da JPL CAD API para %s: %s", des, exc)
            ultima, proxima = None, None

    linhas_famosas.append(Row(
        nome_famoso=nome,
        designacao=des,
        ultima_aproximacao_em=ultima[0] if ultima else None,
        ultima_distancia_km=ultima[1] if ultima else None,
        ultima_velocidade_km_s=ultima[2] if ultima else None,
        proxima_aproximacao_em=proxima[0] if proxima else None,
        proxima_distancia_km=proxima[1] if proxima else None,
        proxima_velocidade_km_s=proxima[2] if proxima else None,
    ))

schema_famosos = StructType([
    StructField("nome_famoso", StringType(), True),
    StructField("designacao", StringType(), True),
    StructField("ultima_aproximacao_em", TimestampType(), True),
    StructField("ultima_distancia_km", DoubleType(), True),
    StructField("ultima_velocidade_km_s", DoubleType(), True),
    StructField("proxima_aproximacao_em", TimestampType(), True),
    StructField("proxima_distancia_km", DoubleType(), True),
    StructField("proxima_velocidade_km_s", DoubleType(), True),
])

spark.createDataFrame(linhas_famosas, schema=schema_famosos).createOrReplaceTempView("asteroides_famosos_tmp")

spark.sql("""
CREATE OR REPLACE TABLE nasa_si.gold.asteroides_famosos_ultima_proxima
COMMENT 'Asteroides famosos com a ultima aproximacao passada e a proxima futura da Terra (distancia em km e velocidade relativa em km/s), consultadas na JPL CAD API por designacao (2000-2100, ate 0.25 au).'
AS
SELECT
  nome_famoso,
  designacao,
  ultima_aproximacao_em,
  round(ultima_distancia_km, 2)     AS ultima_distancia_km,
  round(ultima_velocidade_km_s, 2)  AS ultima_velocidade_km_s,
  proxima_aproximacao_em,
  round(proxima_distancia_km, 2)    AS proxima_distancia_km,
  round(proxima_velocidade_km_s, 2) AS proxima_velocidade_km_s
FROM asteroides_famosos_tmp
ORDER BY proxima_aproximacao_em
""")

display(spark.sql("SELECT * FROM nasa_si.gold.asteroides_famosos_ultima_proxima ORDER BY proxima_aproximacao_em"))

# COMMAND ----------

# DBTITLE 1,Conferência · Gold vs Silver por fonte
display(spark.sql("""
SELECT
  s.fonte,
  s.na_silver,
  g.na_gold,
  (s.na_silver = g.na_gold) AS bate
FROM (
  SELECT fonte, count(*) AS na_silver
  FROM nasa_si.silver.aproximacoes_asteroides
  WHERE aproximacao_em IS NOT NULL
  GROUP BY fonte
) AS s
LEFT JOIN (
  SELECT fonte, sum(total_aproximacoes) AS na_gold
  FROM nasa_si.gold.aproximacoes_por_mes_fonte
  GROUP BY fonte
) AS g
  ON s.fonte = g.fonte
ORDER BY s.fonte
"""))

# COMMAND ----------

# DBTITLE 1,Histórico da tabela Gold
display(spark.sql("DESCRIBE HISTORY nasa_si.gold.aproximacoes_por_mes_fonte"))