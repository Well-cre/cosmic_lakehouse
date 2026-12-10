# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_silver · da Bronze para a Silver, as duas fontes no mesmo contrato
# MAGIC
# MAGIC **NASA Space Intelligence (`nasa_si`) · Camada Silver**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `fonte` (`cad` ou `neows`) |
# MAGIC | **Entra** | `nasa_si.bronze.<fonte>_raw` |
# MAGIC | **Sai** | `nasa_si.silver.aproximacoes_asteroides` · 1 linha = 1 evento de aproximação por `(fonte, id_evento)` |
# MAGIC | **Chave** | `(fonte, id_evento)` |
# MAGIC | **Regra** | Rodar de novo sem novidade não insere nem atualiza nada: a 2ª execução mexe em **zero linhas** |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS nasa_si;
# MAGIC CREATE SCHEMA  IF NOT EXISTS nasa_si.silver;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS nasa_si.silver.aproximacoes_asteroides (
# MAGIC   fonte                   STRING    NOT NULL COMMENT 'Origem da aproximacao: cad (JPL SBDB) ou neows (NASA NeoWs)',
# MAGIC   id_evento               STRING    NOT NULL COMMENT 'Identificador deterministico ou nativo do evento de aproximacao na fonte',
# MAGIC   designacao_objeto       STRING    COMMENT 'Designacao ou nome do asteroide / NEO',
# MAGIC   aproximacao_em          TIMESTAMP COMMENT 'Data/hora da aproximacao maxima em UTC',
# MAGIC   atualizado_em           TIMESTAMP COMMENT 'Timestamp de referencia/revisao do registro para controle do MERGE',
# MAGIC   distancia_min_au        DOUBLE    COMMENT 'Menor distancia em unidades astronomicas (AU)',
# MAGIC   distancia_min_km        DOUBLE    COMMENT 'Menor distancia convertida para quilometros (1 AU = 149597870.7 km)',
# MAGIC   velocidade_rel_km_s     DOUBLE    COMMENT 'Velocidade relativa na aproximacao em km/s',
# MAGIC   diametro_estimado_km    DOUBLE    COMMENT 'Diametro estimado medio em km (quando disponivel na fonte)',
# MAGIC   potencialmente_perigoso BOOLEAN   COMMENT 'Indicador de objeto potencialmente perigoso (PHA), quando disponivel',
# MAGIC   _arquivo_origem         STRING    COMMENT 'Arquivo da landing/Bronze de origem',
# MAGIC   _atualizado_na_silver   TIMESTAMP COMMENT 'Timestamp de gravacao/atualizacao na Silver',
# MAGIC   CONSTRAINT aproximacoes_pk PRIMARY KEY (fonte, id_evento)
# MAGIC )
# MAGIC COMMENT 'Eventos de aproximacao de asteroides padronizados de CAD e NeoWs, deduplicados e validados na Silver.'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

from datetime import timedelta
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.dropdown("fonte", "cad", ["cad", "neows"])

FONTE   = dbutils.widgets.get("fonte").strip().lower()
BRONZE  = f"nasa_si.bronze.{FONTE}_raw"
SILVER  = "nasa_si.silver.aproximacoes_asteroides"
COLUNAS = spark.table(SILVER).columns

print(f"fonte={FONTE}  {BRONZE} -> {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Inspeção rápida da Bronze e definição de escopo
# MAGIC Antes de transformar e aplicar regras de qualidade, conferimos o volume da Bronze e definimos o escopo
# MAGIC registrando a contagem de linhas **antes** e **depois** da filtragem de escopo.

# COMMAND ----------

bronze_raw_df = spark.table(BRONZE)
print("Schema da Bronze:")
bronze_raw_df.printSchema()

total_bronze = bronze_raw_df.count()
print(f"Total de registros na Bronze ({BRONZE}): {total_bronze:,}".replace(",", "."))

watermark_row = (
    spark.table(SILVER)
    .filter(F.col("fonte") == FONTE)
    .agg(F.max("_atualizado_na_silver").alias("ultima_atualizacao"))
    .first()
)
ultima_atualizacao = watermark_row["ultima_atualizacao"] if watermark_row else None

if ultima_atualizacao is not None and "_ingested_at" in bronze_raw_df.columns:
    corte_incremental = ultima_atualizacao - timedelta(minutes=5)
    bronze_df = bronze_raw_df.filter(F.col("_ingested_at") >= F.lit(corte_incremental))
    print(f"Carga incremental ativa (_ingested_at >= {corte_incremental}): {bronze_df.count():,} lote(s)".replace(",", "."))
else:
    bronze_df = bronze_raw_df
    print("Carga inicial completa da Bronze selecionada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Normalização por fonte para o contrato comum da Silver
# MAGIC Cada fonte (`cad` e `neows`) é normalizada para o mesmo schema da tabela `nasa_si.silver.aproximacoes_asteroides`.
# MAGIC Ajuste apenas os caminhos exatos das colunas se o JSON da sua Bronze usar outro nome de campo.

# COMMAND ----------

for t in ["nasa_si.bronze.cad_raw", "nasa_si.bronze.neows_raw"]:
    print("===", t, "===")
    df_tmp = spark.table(t)
    df_tmp.select("mes", "ano", "fonte", "api_count", "records").printSchema()
    df_tmp.select("records").show(2, truncate=120)

# COMMAND ----------

AU_EM_KM = 149597870.7


def _col_origem_arquivo(df):
    if "_source_file" in df.columns:
        return F.coalesce(F.col("_source_file").cast("string"), F.col("fonte").cast("string"))
    return F.col("fonte").cast("string")


def _col_ingested_at(df):
    if "_ingested_at" in df.columns:
        return F.col("_ingested_at").cast("timestamp")
    return F.current_timestamp().cast("timestamp")


def normalizar_cad(df):
    origem_expr = _col_origem_arquivo(df)
    ingested_expr = _col_ingested_at(df)
    base = df.select(
        F.explode("records").alias("r"),
        origem_expr.alias("fonte_lote"),
        ingested_expr.alias("ingested_at_lote"),
    )
    return base.select(
        F.col("r.des").cast("string").alias("designacao_objeto"),
        F.to_timestamp(F.col("r.cd"), "yyyy-MMM-dd HH:mm").alias("aproximacao_em"),
        F.col("ingested_at_lote").cast("timestamp").alias("atualizado_em"),
        F.col("r.dist").cast("double").alias("distancia_min_au"),
        (F.col("r.dist").cast("double") * F.lit(AU_EM_KM)).alias("distancia_min_km"),
        F.col("r.v_rel").cast("double").alias("velocidade_rel_km_s"),
        F.coalesce(F.col("r.diameter").cast("double"), F.lit(None).cast("double")).alias("diametro_estimado_km"),
        F.lit(None).cast("boolean").alias("potencialmente_perigoso"),
        F.col("fonte_lote").cast("string").alias("_arquivo_origem"),
    ).withColumn(
        "id_evento",
        F.sha2(
            F.concat_ws(
                "||",
                F.lit("cad"),
                F.coalesce(F.col("designacao_objeto"), F.lit("")),
                F.coalesce(F.col("aproximacao_em").cast("string"), F.lit("")),
            ),
            256,
        ),
    )


def normalizar_neows(df):
    origem_expr = _col_origem_arquivo(df)
    ingested_expr = _col_ingested_at(df)
    base = (
        df.select(
            F.explode("records").alias("neo"),
            origem_expr.alias("fonte_lote"),
            ingested_expr.alias("ingested_at_lote"),
        )
        .withColumn("cad_item", F.explode("neo.close_approach_data"))
    )
    diam_min = F.col("neo.estimated_diameter.kilometers.estimated_diameter_min").cast("double")
    diam_max = F.col("neo.estimated_diameter.kilometers.estimated_diameter_max").cast("double")

    return base.select(
        F.col("neo.id").cast("string").alias("id_evento_raw"),
        F.col("neo.name").cast("string").alias("designacao_objeto"),
        F.coalesce(
            F.to_timestamp(F.col("cad_item.close_approach_date_full"), "yyyy-MMM-dd HH:mm"),
            F.to_timestamp(F.col("cad_item.close_approach_date"), "yyyy-MM-dd"),
        ).alias("aproximacao_em"),
        F.col("ingested_at_lote").cast("timestamp").alias("atualizado_em"),
        F.col("cad_item.miss_distance.astronomical").cast("double").alias("distancia_min_au"),
        F.col("cad_item.miss_distance.kilometers").cast("double").alias("distancia_min_km"),
        F.col("cad_item.relative_velocity.kilometers_per_second").cast("double").alias("velocidade_rel_km_s"),
        ((diam_min + diam_max) / F.lit(2.0)).cast("double").alias("diametro_estimado_km"),
        F.col("neo.is_potentially_hazardous_asteroid").cast("boolean").alias("potencialmente_perigoso"),
        F.col("fonte_lote").cast("string").alias("_arquivo_origem"),
    ).withColumn(
        "id_evento",
        F.sha2(
            F.concat_ws(
                "||",
                F.lit("neows"),
                F.coalesce(F.col("id_evento_raw"), F.lit("")),
                F.coalesce(F.col("aproximacao_em").cast("string"), F.lit("")),
            ),
            256,
        ),
    ).drop("id_evento_raw")


NORMALIZAR = {"cad": normalizar_cad, "neows": normalizar_neows}

normalizado = (
    NORMALIZAR[FONTE](bronze_df)
    .withColumn("fonte", F.lit(FONTE))
    .withColumn("_atualizado_na_silver", F.current_timestamp())
)

antes_escopo = normalizado.count()
no_escopo = normalizado.filter(
    F.col("id_evento").isNotNull() & F.col("aproximacao_em").isNotNull()
)
depois_escopo = no_escopo.count()

print(
    f"Escopo ({FONTE}) -> antes: {antes_escopo:,} | depois: {depois_escopo:,} | fora do escopo: {antes_escopo - depois_escopo:,}".replace(
        ",", "."
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Data Quality (3 regras baseadas nos dados)
# MAGIC Cada regra mede quantas linhas violam a condição e declara explicitamente o que acontece com elas:
# MAGIC 1. **Chave e aproximação obrigatórias (`id_evento` e `aproximacao_em` não nulos):** linhas inválidas são **descartadas** antes do `MERGE`.
# MAGIC 2. **Distância e velocidade fisicamente plausíveis (`distancia_min_km > 0` e `velocidade_rel_km_s > 0` quando presentes):** linhas fora de faixa física são **descartadas** da Silver para evitar distorção analítica.
# MAGIC 3. **Duplicidade na mesma leva (`count` por `id_evento` > 1):** tratada por janela (`row_number`) mantendo a revisão mais recente (`atualizado_em`), evitando falha por múltiplas linhas no `MERGE`.

# COMMAND ----------

dq_nulos = no_escopo.filter(
    F.col("id_evento").isNull() | F.col("aproximacao_em").isNull()
).count()

dq_fisica = no_escopo.filter(
    (F.col("distancia_min_km").isNotNull() & (F.col("distancia_min_km") <= 0))
    | (F.col("velocidade_rel_km_s").isNotNull() & (F.col("velocidade_rel_km_s") <= 0))
).count()

janela_duplicidade = Window.partitionBy("fonte", "id_evento").orderBy(
    F.col("atualizado_em").desc_nulls_last(),
    F.col("_arquivo_origem").desc_nulls_last(),
)

com_rank = no_escopo.withColumn("_rn", F.row_number().over(janela_duplicidade))
dq_duplicadas = com_rank.filter(F.col("_rn") > 1).count()

print(f"DQ-1 (chaves/data nulas -> DESCARTAR): {dq_nulos}")
print(f"DQ-2 (distancia/velocidade <= 0 -> DESCARTAR): {dq_fisica}")
print(f"DQ-3 (duplicatas por fonte+id_evento -> MANTER MAIS RECENTE): {dq_duplicadas}")

origem_silver = (
    com_rank.filter(
        (F.col("_rn") == 1)
        & (F.col("distancia_min_km").isNull() | (F.col("distancia_min_km") > 0))
        & (F.col("velocidade_rel_km_s").isNull() | (F.col("velocidade_rel_km_s") > 0))
    )
    .drop("_rn")
    .select(*COLUNAS)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · MERGE idempotente na Silver
# MAGIC Insere novos eventos e atualiza apenas quando `s.atualizado_em > t.atualizado_em`.
# MAGIC Na segunda execução sem alteração, **0 linhas** são afetadas.

# COMMAND ----------

def merge_silver(df):
    df.createOrReplaceTempView("origem_silver")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem_silver AS s
        ON t.fonte = '{FONTE}' AND t.fonte = s.fonte AND t.id_evento = s.id_evento
        WHEN MATCHED AND s.atualizado_em > t.atualizado_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


display(merge_silver(origem_silver))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Conferência final da Silver

# COMMAND ----------

display(spark.sql(f"""
    SELECT
        fonte,
        count(*) AS total_linhas,
        count(DISTINCT id_evento) AS ids_distintos,
        count_if(id_evento IS NULL OR aproximacao_em IS NULL) AS chaves_nulas,
        min(aproximacao_em) AS primeira_aproximacao,
        max(aproximacao_em) AS ultima_aproximacao
    FROM {SILVER}
    WHERE fonte = '{FONTE}'
    GROUP BY fonte
"""))