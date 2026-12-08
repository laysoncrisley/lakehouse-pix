# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_silver · da Bronze para a Silver: um município por mês, tipado, conferido e na versão mais nova
# MAGIC
# MAGIC **Lakehouse Pix · passo 4**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `pix.bronze.municipio_raw` · 1 linha = 1 arquivo da landing (um mês, numa data de extração) |
# MAGIC | **Sai** | `pix.silver.transacoes_municipio` · 1 linha = 1 município num mês, na extração mais nova que mudou o dado |
# MAGIC | **Chave** | `(mes, municipio_ibge)` |
# MAGIC | **Versão** | `extraido_em`: a API não tem campo de última atualização, então a data da extração é a versão |
# MAGIC | **Qualidade** | regras que **marcam** a linha (`dq_alertas`) e regras que **param** o pipeline antes do `MERGE` |
# MAGIC | **Regra** | rodar de novo não mexe em nada: o 2º `MERGE` afeta **zero linhas** |
# MAGIC
# MAGIC As promessas da Silver:
# MAGIC 1. **Grão.** O array `value` vira linhas: um município num mês.
# MAGIC 2. **Tipo.** Nomes em `snake_case`, dinheiro em `DECIMAL(18,2)` (nunca `DOUBLE`: soma de `DOUBLE` erra centavo),
# MAGIC    quantidades em `BIGINT`, o mês como `DATE`.
# MAGIC 3. **Escopo.** Tudo o que a API mandou fica, inclusive o mês corrente, que é **parcial**. Quem compara meses
# MAGIC    filtra na Gold.
# MAGIC 4. **Versão.** `MERGE` por `(mes, municipio_ibge)`: entra o que é novo, atualiza só quando uma extração mais
# MAGIC    nova trouxe **valores diferentes**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato da Silver
# MAGIC Schema explícito, com `COMMENT` em cada coluna (aparece no Catalog Explorer). `PRIMARY KEY` no Unity Catalog é
# MAGIC informativa: documenta a chave, mas quem impede duplicata é o `MERGE`. O Change Data Feed guarda o antes e o
# MAGIC depois de cada revisão do mês corrente.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS pix.silver;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS pix.silver.transacoes_municipio (
# MAGIC   mes                    DATE          NOT NULL COMMENT 'Primeiro dia do mês de referência (AnoMes da API)',
# MAGIC   municipio_ibge         INT           NOT NULL COMMENT 'Código IBGE do município, 7 dígitos. Os 2 primeiros são a UF. 0 = não informado pela API (linha N/D)',
# MAGIC   municipio              STRING        COMMENT 'Nome do município, como a API manda (maiúsculas)',
# MAGIC   uf_ibge                INT           COMMENT 'Código IBGE da UF (Estado_Ibge)',
# MAGIC   uf                     STRING        COMMENT 'Sigla da UF, derivada de uf_ibge',
# MAGIC   estado                 STRING        COMMENT 'Nome do estado, como a API manda',
# MAGIC   regiao                 STRING        COMMENT 'Região: NORTE, NORDESTE, SUDESTE, SUL, CENTRO-OESTE',
# MAGIC   capital                BOOLEAN       COMMENT 'True para as 27 capitais (lista fixa de códigos IBGE)',
# MAGIC   vl_pagador_pf          DECIMAL(18,2) COMMENT 'R$ pagos por pessoas físicas do município',
# MAGIC   qt_pagador_pf          BIGINT        COMMENT 'Transações pagas por pessoas físicas',
# MAGIC   vl_pagador_pj          DECIMAL(18,2) COMMENT 'R$ pagos por empresas do município',
# MAGIC   qt_pagador_pj          BIGINT        COMMENT 'Transações pagas por empresas',
# MAGIC   vl_recebedor_pf        DECIMAL(18,2) COMMENT 'R$ recebidos por pessoas físicas do município',
# MAGIC   qt_recebedor_pf        BIGINT        COMMENT 'Transações recebidas por pessoas físicas',
# MAGIC   vl_recebedor_pj        DECIMAL(18,2) COMMENT 'R$ recebidos por empresas do município',
# MAGIC   qt_recebedor_pj        BIGINT        COMMENT 'Transações recebidas por empresas',
# MAGIC   qt_pes_pagador_pf      BIGINT        COMMENT 'Pessoas físicas distintas que pagaram',
# MAGIC   qt_pes_pagador_pj      BIGINT        COMMENT 'Empresas distintas que pagaram',
# MAGIC   qt_pes_recebedor_pf    BIGINT        COMMENT 'Pessoas físicas distintas que receberam',
# MAGIC   qt_pes_recebedor_pj    BIGINT        COMMENT 'Empresas distintas que receberam',
# MAGIC   dq_alertas             ARRAY<STRING> COMMENT 'Regras de qualidade que a linha viola. Vazio = limpa. A linha fica na Silver, marcada',
# MAGIC   extraido_em            DATE          COMMENT 'Data da extração que trouxe esta versão. É a versão do MERGE',
# MAGIC   _hash                  STRING        COMMENT 'sha2 dos valores de negócio: o MERGE só atualiza se ele mudar',
# MAGIC   _arquivo_origem        STRING        COMMENT 'Arquivo da landing de onde a versão atual veio',
# MAGIC   _atualizado_na_silver  TIMESTAMP     COMMENT 'Quando o MERGE gravou esta versão',
# MAGIC   CONSTRAINT transacoes_municipio_pk PRIMARY KEY (mes, municipio_ibge)
# MAGIC )
# MAGIC COMMENT 'Transações Pix liquidadas por município e mês (API do Banco Central), na extração mais nova. O mês corrente é parcial: compare só meses fechados'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE       = "pix.bronze.municipio_raw"
SILVER       = "pix.silver.transacoes_municipio"
QUALIDADE    = "pix.silver.qualidade_execucoes"
COLUNAS      = spark.table(SILVER).columns          # o contrato, lido da própria tabela
MES_CORRENTE = datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y-%m-01")

# sim = depois do MERGE, roda o MERGE de novo e falha se ele mexer em alguma linha (seção 5)
dbutils.widgets.dropdown("prova_idempotencia", "sim", ["sim", "nao"])
PROVA_IDEMPOTENCIA = dbutils.widgets.get("prova_idempotencia") == "sim"

print(f"{BRONZE} -> {SILVER}   mês corrente: {MES_CORRENTE}   prova_idempotencia={PROVA_IDEMPOTENCIA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Grão: uma linha por município e mês
# MAGIC Cada linha da Bronze tem uns 5.570 municípios dentro de `value`. O `explode` transforma cada um numa linha e
# MAGIC leva junto a data da extração e o arquivo de origem.

# COMMAND ----------

bronze = spark.table(BRONZE)
explodido = bronze.select("extraido_em", "_source_file", F.explode("value").alias("v"))

print(f"Bronze:    {bronze.count():>8,} linhas (arquivos)".replace(",", "."))
print(f"explodido: {explodido.count():>8,} linhas (município x mês x extração)".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Tipo: da API para o contrato
# MAGIC
# MAGIC | Silver | API | Decisão |
# MAGIC |---|---|---|
# MAGIC | `mes` | `AnoMes` (`202506`) | vira `DATE` (`2025-06-01`): ordena, filtra e agrupa por ano sem gambiarra de texto |
# MAGIC | `vl_*` | `VL_*` | `DECIMAL(18,2)`. O maior município passa de R$ 100 bilhões por mês: cabe com folga em 16 dígitos |
# MAGIC | `qt_*`, `qt_pes_*` | `QT_*`, `QT_PES_*` | `BIGINT` |
# MAGIC | `uf` | não existe | derivada de `Estado_Ibge`: a Gold agrupa por sigla |
# MAGIC | `capital` | não existe | lista fixa dos 27 códigos IBGE. Uma conferência confere que as 27 aparecem em todo mês fechado |
# MAGIC | `_hash` | não existe | resumo dos valores de negócio: é o que diz se uma extração nova **mudou** alguma coisa |

# COMMAND ----------

UF_SIGLA = {
    11: "RO", 12: "AC", 13: "AM", 14: "RR", 15: "PA", 16: "AP", 17: "TO",
    21: "MA", 22: "PI", 23: "CE", 24: "RN", 25: "PB", 26: "PE", 27: "AL", 28: "SE", 29: "BA",
    31: "MG", 32: "ES", 33: "RJ", 35: "SP",
    41: "PR", 42: "SC", 43: "RS",
    50: "MS", 51: "MT", 52: "GO", 53: "DF",
}

CAPITAIS = [
    1100205, 1200401, 1302603, 1400100, 1501402, 1600303, 1721000,           # Norte
    2111300, 2211001, 2304400, 2408102, 2507507, 2611606, 2704302, 2800308,  # Nordeste
    2927408,
    3106200, 3205309, 3304557, 3550308,                                      # Sudeste
    4106902, 4205407, 4314902,                                               # Sul
    5002704, 5103403, 5208707, 5300108,                                      # Centro-Oeste
]

VALORES = ["vl_pagador_pf", "vl_pagador_pj", "vl_recebedor_pf", "vl_recebedor_pj"]
QUANTIDADES = ["qt_pagador_pf", "qt_pagador_pj", "qt_recebedor_pf", "qt_recebedor_pj",
               "qt_pes_pagador_pf", "qt_pes_pagador_pj", "qt_pes_recebedor_pf", "qt_pes_recebedor_pj"]
MEDIDAS = VALORES + QUANTIDADES

mapa_uf = F.create_map(*[F.lit(x) for par in UF_SIGLA.items() for x in par])


def valor(campo):
    return F.round(F.col(f"v.{campo}"), 2).cast("decimal(18,2)")


def quantidade(campo):
    return F.col(f"v.{campo}").cast("bigint")


# Todo mês a API manda uma linha sem município: Municipio = 'N/D', Estado = 'NAO INFORMADO', códigos nulos.
# É dinheiro de verdade (Pix que o Banco Central não atribuiu a nenhum município), então a linha FICA, com a
# chave substituta 0 e a marca 'municipio_nao_informado'. Quem pergunta sobre municípios filtra municipio_ibge > 0.
MUNICIPIO_NAO_INFORMADO = 0

tipado = explodido.select(
    F.to_date(F.col("v.AnoMes").cast("string"), "yyyyMM").alias("mes"),
    F.coalesce(F.col("v.Municipio_Ibge").cast("int"), F.lit(MUNICIPIO_NAO_INFORMADO)).alias("municipio_ibge"),
    F.col("v.Municipio").alias("municipio"),
    F.col("v.Estado_Ibge").cast("int").alias("uf_ibge"),
    mapa_uf[F.col("v.Estado_Ibge").cast("int")].alias("uf"),
    F.col("v.Estado").alias("estado"),
    F.col("v.Regiao").alias("regiao"),
    F.coalesce(F.col("v.Municipio_Ibge").cast("int").isin(CAPITAIS), F.lit(False)).alias("capital"),
    valor("VL_PagadorPF").alias("vl_pagador_pf"),
    quantidade("QT_PagadorPF").alias("qt_pagador_pf"),
    valor("VL_PagadorPJ").alias("vl_pagador_pj"),
    quantidade("QT_PagadorPJ").alias("qt_pagador_pj"),
    valor("VL_RecebedorPF").alias("vl_recebedor_pf"),
    quantidade("QT_RecebedorPF").alias("qt_recebedor_pf"),
    valor("VL_RecebedorPJ").alias("vl_recebedor_pj"),
    quantidade("QT_RecebedorPJ").alias("qt_recebedor_pj"),
    quantidade("QT_PES_PagadorPF").alias("qt_pes_pagador_pf"),
    quantidade("QT_PES_PagadorPJ").alias("qt_pes_pagador_pj"),
    quantidade("QT_PES_RecebedorPF").alias("qt_pes_recebedor_pf"),
    quantidade("QT_PES_RecebedorPJ").alias("qt_pes_recebedor_pj"),
    F.col("extraido_em"),
    F.col("_source_file").alias("_arquivo_origem"),
)

NEGOCIO = ["municipio", "uf_ibge", "estado", "regiao"] + MEDIDAS
tipado = tipado.withColumn(
    "_hash", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in NEGOCIO]), 256)
)

display(tipado.where("capital").orderBy(F.desc("mes"), F.desc("vl_recebedor_pj")).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Versão: uma linha por chave, a da extração mais nova
# MAGIC Depois de mais de um dia de extração, o mesmo `(mes, municipio_ibge)` aparece uma vez por `extraido_em`. O `MERGE`
# MAGIC exige no máximo uma linha da origem por chave, ou falha com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`.
# MAGIC A janela fica com a extração mais nova.

# COMMAND ----------

mais_nova = (Window.partitionBy("mes", "municipio_ibge")
                   .orderBy(F.col("extraido_em").desc(), F.col("_arquivo_origem").desc()))

origem = (tipado
          .withColumn("_ordem", F.row_number().over(mais_nova))
          .where("_ordem = 1")
          .drop("_ordem"))

print(f"antes:  {tipado.count():>8,} linhas".replace(",", "."))
print(f"depois: {origem.count():>8,} linhas, uma por (mes, municipio_ibge)".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Data quality
# MAGIC Toda regra aqui saiu de olhar o dado, e não de palpite. Cada uma tem **uma decisão escrita**:
# MAGIC
# MAGIC | Regra | Por que existe | Decisão |
# MAGIC |---|---|---|
# MAGIC | `chave_nula` | sem `mes` ou `municipio_ibge` não há `MERGE` possível. Na 1ª execução ela pegou **74 linhas reais**, uma por mês: a linha `N/D` da API, tratada abaixo | **para o pipeline** |
# MAGIC | `municipio_nao_informado` | a API manda todo mês uma linha `N/D` / `NAO INFORMADO`, sem código. É Pix de verdade, sem município atribuído. Recebe a chave substituta `municipio_ibge = 0` | marca a linha. A Gold filtra `municipio_ibge > 0` |
# MAGIC | `mes_no_futuro` | dado de um mês que ainda não começou é erro da fonte ou do código | **para o pipeline** |
# MAGIC | `capitais_faltando` | as 27 capitais têm que estar em todo mês **fechado**: se faltar uma, a extração veio incompleta ou a lista está errada. O mês corrente fica de fora porque é parcial: nos primeiros dias, uma capital pode ainda não ter aparecido na API sem que haja erro, e o Job cairia à toa | **para o pipeline** |
# MAGIC | `valor_negativo` | valor e quantidade de transação liquidada não podem ser negativos | marca a linha |
# MAGIC | `pessoas_maior_que_transacoes` | `qt_pes_*` conta pessoas distintas: não pode passar do número de transações do mesmo tipo | marca a linha |
# MAGIC | `codigo_fora_da_uf` | os 2 primeiros dígitos do código IBGE são a UF: se não batem, o município está na UF errada ou o código é inválido | marca a linha |
# MAGIC | `sem_movimento` | município com valor zero nos quatro sentidos: possível, mas suspeito | marca a linha |
# MAGIC
# MAGIC Por que **marcar** e não apagar: a Silver é o registro do que a fonte disse. Quem decide se usa linha marcada é a
# MAGIC Gold, onde a pergunta é conhecida. As regras que **param** são as que deixariam a Silver errada para todo mundo.
# MAGIC
# MAGIC Cada execução grava o resultado em `pix.silver.qualidade_execucoes`: o histórico da qualidade, regra por regra.

# COMMAND ----------

REGRAS_QUE_MARCAM = {
    "valor_negativo":
        " OR ".join(f"{c} < 0" for c in MEDIDAS),
    "pessoas_maior_que_transacoes":
        "qt_pes_pagador_pf > qt_pagador_pf OR qt_pes_pagador_pj > qt_pagador_pj OR "
        "qt_pes_recebedor_pf > qt_recebedor_pf OR qt_pes_recebedor_pj > qt_recebedor_pj",
    "municipio_nao_informado":
        f"municipio_ibge = {MUNICIPIO_NAO_INFORMADO}",
    "codigo_fora_da_uf":
        f"municipio_ibge <> {MUNICIPIO_NAO_INFORMADO} AND ("
        "municipio_ibge NOT BETWEEN 1000000 AND 9999999 OR CAST(municipio_ibge DIV 100000 AS INT) <> uf_ibge "
        "OR uf IS NULL)",
    "sem_movimento":
        " AND ".join(f"{c} = 0" for c in VALORES),
}

alertas = F.array(*[F.when(F.expr(regra), F.lit(nome)) for nome, regra in REGRAS_QUE_MARCAM.items()])
origem = origem.withColumn("dq_alertas", F.filter(alertas, lambda x: x.isNotNull()))
origem.cache()

# as regras que param, calculadas sobre a origem inteira. capitais_faltando olha só os meses fechados:
# o mês corrente é parcial, e uma capital ainda ausente nos primeiros dias não é erro
fechados = origem.where(F.col("mes") < F.lit(MES_CORRENTE).cast("date"))
meses_com_capitais_faltando = (fechados.where("capital").groupBy("mes").count()
                               .where("count <> 27").count()
                               + fechados.select("mes").distinct()
                                 .join(fechados.where("capital").select("mes").distinct(), "mes", "left_anti").count())

REGRAS_QUE_PARAM = {
    "chave_nula":        origem.where("mes IS NULL OR municipio_ibge IS NULL").count(),
    "mes_no_futuro":     origem.where(F.col("mes") > F.lit(MES_CORRENTE).cast("date")).count(),
    "capitais_faltando": meses_com_capitais_faltando,
}

total = origem.count()
resultado = (
    [(nome, "para o pipeline", n) for nome, n in REGRAS_QUE_PARAM.items()]
    + [(nome, "marca a linha", origem.where(F.array_contains("dq_alertas", nome)).count())
       for nome in REGRAS_QUE_MARCAM]
)
qualidade = (spark.createDataFrame(resultado, "regra string, decisao string, violacoes long")
             .withColumn("linhas_avaliadas", F.lit(total))
             .withColumn("pct", F.round(100 * F.col("violacoes") / F.col("linhas_avaliadas"), 4))
             .withColumn("executado_em", F.current_timestamp()))

qualidade.write.mode("append").saveAsTable(QUALIDADE)
display(qualidade)

# COMMAND ----------

# MAGIC %md
# MAGIC Antes de seguir, **olhe as linhas marcadas**. Uma regra com muitas violações pode estar errada, e não o dado:
# MAGIC foi o que a profundidade negativa ensinou na aula 3.

# COMMAND ----------

display(origem.where(F.size("dq_alertas") > 0)
              .groupBy("dq_alertas", "regiao").count()
              .orderBy(F.desc("count")))

display(origem.where(F.size("dq_alertas") > 0)
              .select("mes", "municipio_ibge", "municipio", "uf", "dq_alertas", *VALORES)
              .orderBy("mes")
              .limit(50))

# COMMAND ----------

falhas = {nome: n for nome, n in REGRAS_QUE_PARAM.items() if n > 0}
if falhas:
    raise Exception(f"Data quality: regras que param o pipeline foram violadas, nada gravado na Silver: {falhas}")
print("regras que param: nenhuma violação. Seguindo para o MERGE.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · MERGE
# MAGIC
# MAGIC | A origem traz | A Silver tem | O que acontece |
# MAGIC |---|---|---|
# MAGIC | uma chave nova | nada | **INSERT** |
# MAGIC | a chave, de uma extração mais nova **e** com valores diferentes (`_hash`) | a versão anterior | **UPDATE** |
# MAGIC | a chave, de uma extração mais nova, com os **mesmos** valores | a chave | nada: mês fechado reextraído não reescreve linha |
# MAGIC | a chave, de uma extração igual ou mais velha | a chave | nada: o passado não sobrescreve o presente |
# MAGIC
# MAGIC Sem o `_hash`, toda reextração de mês fechado reescreveria 5.572 linhas iguais, e o Change Data Feed ficaria
# MAGIC cheio de "revisões" que não mudaram nada.

# COMMAND ----------

def merge_silver(df):
    (df.withColumn("_atualizado_na_silver", F.current_timestamp())
       .select(*COLUNAS)
       .createOrReplaceTempView("origem"))
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.mes = s.mes AND t.municipio_ibge = s.municipio_ibge
        WHEN MATCHED AND s.extraido_em > t.extraido_em AND s._hash <> t._hash THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


display(merge_silver(origem))

# COMMAND ----------

# MAGIC %md
# MAGIC ### A prova de idempotência: o 2º `MERGE` afeta zero linhas
# MAGIC Com `prova_idempotencia = sim` (o default, e o que o Job manda), a célula abaixo roda o **mesmo** `MERGE`, com a
# MAGIC **mesma** origem, logo depois do primeiro. Tudo o que a origem traz já está na Silver com a mesma `extraido_em`,
# MAGIC então nenhuma condição do `MERGE` casa: o esperado é `num_affected_rows = 0`. Se der outro número, a célula
# MAGIC **falha**: a Silver estaria sendo reescrita a cada execução. É a prova que vai na entrega, e ela sai também no Job.

# COMMAND ----------

if PROVA_IDEMPOTENCIA:
    segundo_merge = merge_silver(origem)
    display(segundo_merge)
    afetadas = segundo_merge.first()["num_affected_rows"]
    if afetadas != 0:
        raise Exception(
            f"Idempotência quebrada: o 2º MERGE, com a mesma origem, afetou {afetadas} linha(s) em vez de 0. "
            "Rodar o pipeline de novo está reescrevendo a Silver: confira a condição do WHEN MATCHED e o _hash.")
    print("2º MERGE: num_affected_rows = 0. Rodar de novo não muda nada.")
else:
    print("prova_idempotencia=nao: 2º MERGE não executado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências: a Silver contra a Bronze
# MAGIC Cada chave distinta da Bronze tem que virar exatamente uma linha na Silver. Se `bate` for falso, a célula
# MAGIC **falha** e derruba o Job: a Silver perdeu ou duplicou linha no caminho.

# COMMAND ----------

conferencia = spark.sql(f"""
    WITH bronze AS (
            -- count(DISTINCT a, b) ignora as linhas em que a ou b é nulo: sem o coalesce, as 74 linhas N/D somem da conta
      SELECT count(DISTINCT v.AnoMes, coalesce(v.Municipio_Ibge, 0)) AS chaves
      FROM (SELECT explode(value) AS v FROM {BRONZE})
    )
    SELECT (SELECT chaves FROM bronze)                    AS chaves_na_bronze,
           count(*)                                       AS linhas_na_silver,
           count(DISTINCT mes, municipio_ibge)            AS chaves_na_silver,
           count(*) = (SELECT chaves FROM bronze)         AS bate,
           count(DISTINCT mes)                            AS meses,
           min(mes)                                       AS primeiro_mes,
           max(mes)                                       AS ultimo_mes
    FROM {SILVER}
""")
display(conferencia)

c = conferencia.first()
if not c.bate:
    raise Exception(f"Silver × Bronze não bate: {c.chaves_na_bronze} chave(s) distinta(s) na Bronze e "
                    f"{c.linhas_na_silver} linha(s) na Silver")

# COMMAND ----------

display(spark.sql(f"""
    SELECT mes,
           count(*)                        AS municipios,
           count_if(capital)               AS capitais,
           count_if(size(dq_alertas) > 0)  AS marcadas,
           sum(vl_pagador_pf + vl_pagador_pj) AS valor_pago
    FROM {SILVER}
    GROUP BY mes
    ORDER BY mes
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### As decisões de escopo, com a contagem de linhas
# MAGIC A Silver guarda **tudo** o que a API mandou. Duas decisões de escopo mantêm na tabela linhas que uma pergunta de
# MAGIC negócio não usaria: o **mês corrente**, que é parcial, e a linha **N/D** de cada mês, com a chave substituta
# MAGIC `municipio_ibge = 0`. Nenhuma das duas é apagada: a Gold filtra meses fechados e linhas sem `dq_alertas`. A tabela
# MAGIC abaixo mostra quantas linhas cada decisão afeta.

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'mês corrente (parcial) mantido na Silver'      AS decisao, count_if(mes = DATE'{MES_CORRENTE}') AS linhas FROM {SILVER}
    UNION ALL
    SELECT 'linha N/D (municipio_ibge = 0) mantida e marcada', count_if(municipio_ibge = 0)          FROM {SILVER}
    UNION ALL
    SELECT 'linhas marcadas por alguma regra de DQ',          count_if(size(dq_alertas) > 0)         FROM {SILVER}
    UNION ALL
    SELECT 'linhas limpas',                                   count_if(size(dq_alertas) = 0)         FROM {SILVER}
    UNION ALL
    SELECT 'total',                                           count(*)                               FROM {SILVER}
"""))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · As revisões que entraram (Change Data Feed)
# MAGIC O 2º `MERGE = 0` prova que rodar de novo **não** mexe em nada. Falta provar o outro lado: quando a fonte muda, a
# MAGIC Silver **muda junto**. Antes da correção do `extraido_em`, o 2º `MERGE` dava 0 pelo motivo errado: nem o 1º
# MAGIC atualizava.
# MAGIC
# MAGIC - O **mês corrente** é reextraído todo dia, e o anterior também, porque ainda pode receber revisão. Cada dia vira um
# MAGIC   arquivo novo na landing (`extraido_em=AAAAMMDD.json`).
# MAGIC - O **`_hash`** decide se mudou: extração mais nova com os mesmos valores não reescreve a linha.
# MAGIC - O **Change Data Feed** guarda o antes (`update_preimage`) e o depois (`update_postimage`) de cada linha atualizada.
# MAGIC
# MAGIC O esperado: inserções no primeiro `MERGE` e, depois, atualizações **só** no mês corrente e no anterior. Se a
# MAGIC consulta vier sem atualização, não é erro: o Job ainda não rodou com `extrair=sim` em dois dias diferentes.

# COMMAND ----------

mudancas = spark.sql(f"""
    SELECT _commit_version,
           _change_type,
           count(*) AS linhas,
           min(mes) AS mes_minimo,
           max(mes) AS mes_maximo
    FROM table_changes('{SILVER}', 1)
    GROUP BY _commit_version, _change_type
    ORDER BY _commit_version, _change_type
""")
display(mudancas)

atualizadas = (mudancas.where("_change_type = 'update_postimage'")
                       .agg(F.sum("linhas").alias("linhas"), F.min("mes_minimo").alias("de"),
                            F.max("mes_maximo").alias("ate"))
                       .first())
if not atualizadas.linhas:
    print("nenhuma revisão ainda: rode o Job em outro dia com extrair=sim")
else:
    print(f"revisões: {atualizadas.linhas:,} linha(s) atualizada(s), de {atualizadas.de} a {atualizadas.ate}"
          .replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Antes e depois: São Paulo no mês corrente
# MAGIC Uma capital como exemplo (`municipio_ibge = 3550308`): o valor pago por pessoas físicas na versão anterior e na
# MAGIC versão nova, lado a lado, com a data da extração de cada uma.

# COMMAND ----------

antes_depois = spark.sql(f"""
    SELECT _commit_version,
           _commit_timestamp,
           _change_type,
           mes,
           municipio,
           extraido_em,
           vl_pagador_pf
    FROM table_changes('{SILVER}', 1)
    WHERE municipio_ibge = 3550308
      AND mes = DATE'{MES_CORRENTE}'
      AND _change_type IN ('update_preimage', 'update_postimage')
    ORDER BY _commit_version, _change_type DESC     -- preimage antes de postimage
""")
if antes_depois.isEmpty():
    print("nenhuma revisão ainda: rode o Job em outro dia com extrair=sim")
else:
    display(antes_depois)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC A Silver não tem checkpoint: é derivada da Bronze inteira a cada execução. Apagar e rodar de novo reconstrói tudo.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {SILVER}")
# spark.sql(f"DROP TABLE IF EXISTS {QUALIDADE}")