# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_ingestao · Pix por município, da API do Banco Central até a landing
# MAGIC
# MAGIC **Lakehouse Pix · extração (passo 2) e carga na Bronze com Auto Loader (passo 3)**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Fonte** | API Olinda do Banco Central, `Pix_DadosAbertos` › `TransacoesPixPorMunicipio` (sem chave) |
# MAGIC | **Fatia** | o mês (`AnoMes`, formato `AAAAMM`) |
# MAGIC | **Parâmetros** | `inicio` e `fim` (meses `AAAAMM`; `inicio` vazio = mês anterior, `fim` vazio = mês corrente) · `extrair` (`sim` ou `nao`) |
# MAGIC | **Sai** | `/Volumes/pix/bronze/landing/pix/municipio/ano_mes=AAAAMM/extraido_em=AAAAMMDD.json` e `pix.bronze.municipio_raw` |
# MAGIC | **Memória** | `/Volumes/pix/bronze/checkpoints/pix/municipio`: o checkpoint deriva do mesmo tópico da landing |
# MAGIC | **Regra** | só grava o que foi conferido. Um mês que não passa nas conferências não vira arquivo |
# MAGIC
# MAGIC ## O contrato da API, descoberto no teste
# MAGIC
# MAGIC | Comportamento | Consequência no código |
# MAGIC |---|---|
# MAGIC | `DataBase` = "deste mês **em diante**", e não "este mês" | o pedido usa `DataBase` **e** `$filter=AnoMes eq AAAAMM`: um mês por chamada |
# MAGIC | não há contagem total (`@odata.count` volta vazio) | a conferência é sobre o que veio: mês certo, município sem repetição, mês não vazio |
# MAGIC | o mês corrente já aparece, parcial, e muda ao longo do mês | o arquivo leva a **data da extração** no caminho: cada dia gera uma versão nova, e a Silver fica com a mais nova |
# MAGIC | de 5.571 para 5.572 municípios em out/2025 | nenhum número fixo de municípios vira regra: só um aviso |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS pix;
# MAGIC CREATE SCHEMA  IF NOT EXISTS pix.bronze;
# MAGIC CREATE VOLUME  IF NOT EXISTS pix.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS pix.bronze.checkpoints;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros
# MAGIC Os defaults servem para quem roda na mão pela primeira vez: o histórico inteiro, desde o lançamento do Pix
# MAGIC (nov/2020), até o mês corrente.
# MAGIC
# MAGIC No Job, o `inicio` chega **vazio**, e vazio quer dizer **o mês anterior ao corrente** (no fuso de Brasília). Assim o
# MAGIC Job baixa só os meses que ainda mudam: o anterior, que pode receber revisão nos primeiros dias, e o corrente,
# MAGIC que é parcial. Em 06/12/2026, por exemplo, `inicio = 202611` e `fim = 202612`: 2 meses, e não mais de 70, o que
# MAGIC gastaria a cota diária do Free Edition.
# MAGIC
# MAGIC | Parâmetro | Vazio quer dizer |
# MAGIC |---|---|
# MAGIC | `inicio` | o mês anterior ao corrente |
# MAGIC | `fim` | o mês corrente |

# COMMAND ----------

import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

API      = "https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata"
RECURSO  = "TransacoesPixPorMunicipio"
TOPICO   = "pix/municipio"
LANDING  = f"/Volumes/pix/bronze/landing/{TOPICO}"
CKPT     = f"/Volumes/pix/bronze/checkpoints/{TOPICO}"
TABELA   = f"pix.bronze.{TOPICO.split('/')[-1]}_raw"          # pix.bronze.municipio_raw

dbutils.widgets.text("inicio", "202011")
dbutils.widgets.text("fim", "")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

AGORA       = datetime.now(ZoneInfo("America/Sao_Paulo"))   # o calendário do Pix é o de Brasília
MES_CORRENTE = AGORA.strftime("%Y%m")
EXTRAIDO_EM = AGORA.strftime("%Y%m%d")

MES_ANTERIOR = (f"{AGORA.year - 1}12" if AGORA.month == 1
                else f"{AGORA.year}{AGORA.month - 1:02d}")   # ainda pode receber revisão nos primeiros dias

INICIO  = dbutils.widgets.get("inicio").strip() or MES_ANTERIOR
FIM     = dbutils.widgets.get("fim").strip() or MES_CORRENTE
EXTRAIR = dbutils.widgets.get("extrair") == "sim"


def meses_entre(inicio, fim):
    """Lista os meses AAAAMM de inicio até fim, inclusive."""
    ano, mes = int(inicio[:4]), int(inicio[4:])
    meses = []
    while f"{ano}{mes:02d}" <= fim:
        meses.append(f"{ano}{mes:02d}")
        ano, mes = (ano + 1, 1) if mes == 12 else (ano, mes + 1)
    return meses


MESES = meses_entre(INICIO, FIM)
if not MESES:
    raise ValueError(f"inicio={INICIO} depois de fim={FIM}")
if FIM > MES_CORRENTE:
    raise ValueError(f"fim={FIM} está no futuro (mês corrente: {MES_CORRENTE})")

print(f"meses {MESES[0]} a {MESES[-1]} ({len(MESES)})  extrair={EXTRAIR}  extraido_em={EXTRAIDO_EM}")
print(f"  -> {LANDING}/ano_mes=AAAAMM/extraido_em={EXTRAIDO_EM}.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Chamar a API com nova tentativa
# MAGIC Mesma regra da aula 2: `429` e `5xx` são problema passageiro do servidor, então repete com espera de
# MAGIC 1, 2, 4, 8 e 16 segundos. Queda de conexão e tempo esgotado também. Qualquer outro `4xx` quer dizer que o
# MAGIC pedido está errado: falha na hora, porque repetir dá o mesmo erro.

# COMMAND ----------

def url_do_mes(ano_mes):
    return (f"{API}/{RECURSO}(DataBase=@DataBase)"
            f"?@DataBase='{ano_mes}'"
            f"&$filter=AnoMes eq {ano_mes}"
            f"&$format=json")


def chamar(url, tentativas=5):
    for i in range(tentativas):
        try:
            r = requests.get(url, timeout=120)
        except (requests.ConnectionError, requests.Timeout) as erro:
            print(f"  {type(erro).__name__}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {r.status_code}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        r.raise_for_status()
        return r
    raise RuntimeError(f"sem resposta depois de {tentativas} tentativas: {url}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Extrair um mês: pedir, conferir, gravar
# MAGIC A API não informa um total, então a conferência olha para o que veio:
# MAGIC
# MAGIC | Conferência | Se falhar |
# MAGIC |---|---|
# MAGIC | não há `@odata.nextLink` (a resposta não foi cortada em páginas) | erro: faltaria dado |
# MAGIC | todas as linhas são do mês pedido | erro: o filtro não funcionou |
# MAGIC | nenhum `Municipio_Ibge` repetido no mês | erro: a chave da Silver não seria única |
# MAGIC | o mês não está vazio | erro, exceto no mês corrente, que pode não ter dado no dia 1 |
# MAGIC | o mês tem 5.500 municípios ou mais | só **aviso**: o número de municípios muda com o tempo |
# MAGIC
# MAGIC O arquivo é gravado **byte a byte** (`r.content`), sem reprocessar o JSON: a landing guarda o que a API disse.

# COMMAND ----------

def extrair_mes(ano_mes):
    r = chamar(url_do_mes(ano_mes))
    dados = r.json()

    if "@odata.nextLink" in dados:
        raise ValueError("a resposta veio paginada (@odata.nextLink): faltam linhas")

    linhas = dados["value"]
    n = len(linhas)

    if n == 0:
        if ano_mes == MES_CORRENTE:
            print(f"· {ano_mes}       0  mês corrente ainda sem dado: nada gravado")
            return 0
        raise ValueError("mês vazio")

    meses_vindos = {linha["AnoMes"] for linha in linhas}
    if meses_vindos != {int(ano_mes)}:
        raise ValueError(f"pedi {ano_mes}, vieram {sorted(meses_vindos)}")

    municipios = {linha["Municipio_Ibge"] for linha in linhas}
    if len(municipios) != n:
        raise ValueError(f"{n - len(municipios)} município(s) repetido(s)")

    destino = f"{LANDING}/ano_mes={ano_mes}/extraido_em={EXTRAIDO_EM}.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(r.content)

    aviso = "  ⚠ menos de 5.500 municípios" if n < 5500 else ""
    print(f"✓ {ano_mes}  {n:>6,}{aviso}".replace(",", "."))
    return n


def extrair_meses(meses):
    falhas, total = [], 0
    for ano_mes in meses:
        try:
            total += extrair_mes(ano_mes)
        except Exception as erro:
            falhas.append((ano_mes, str(erro)))
            print(f"✗ {ano_mes}  {erro}")
        time.sleep(1)          # gentileza com a API do Banco Central
    print(f"total  {total:,} linhas em {len(meses) - len(falhas)} mês(es)".replace(",", "."))
    if falhas:
        raise Exception(f"{len(falhas)} mês(es) falharam: {falhas}")

# COMMAND ----------

if EXTRAIR:
    extrair_meses(MESES)
else:
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · O que está na landing

# COMMAND ----------

arquivos = []
for raiz, _, nomes in os.walk(LANDING):
    for nome in nomes:
        caminho = os.path.join(raiz, nome)
        arquivos.append((caminho.replace(LANDING + "/", ""), os.path.getsize(caminho)))

arquivos.sort()
meses_na_landing = {a.split("/")[0] for a, _ in arquivos}
print(f"{len(arquivos)} arquivo(s), {len(meses_na_landing)} mês(es), "
      f"{sum(t for _, t in arquivos) / 1e6:.1f} MB")
display(spark.createDataFrame(arquivos, "arquivo string, bytes long"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Carga: landing → Bronze (Auto Loader)
# MAGIC Uma linha da Bronze = **um arquivo da landing** = uma resposta da API (um mês, numa data de extração).
# MAGIC O Auto Loader lê só os arquivos que o checkpoint ainda não viu: rodar de novo no mesmo dia grava zero linhas.
# MAGIC Amanhã, os arquivos com `extraido_em` novo entram como linhas novas, e a Bronze guarda as duas versões do mês.
# MAGIC Escolher a mais nova é trabalho da Silver.
# MAGIC
# MAGIC | Opção | Por quê |
# MAGIC |---|---|
# MAGIC | `multiLine` | cada arquivo é **um** objeto JSON: `{"@odata.context": ..., "value": [...]}` |
# MAGIC | `cloudFiles.inferColumnTypes` | `value` vira array de struct, com números como número, e não texto |
# MAGIC | `cloudFiles.partitionColumns` | a pasta `ano_mes=` vira coluna |
# MAGIC | `_metadata.file_path` | `extraido_em=AAAAMMDD` está no **nome do arquivo**, e não numa pasta: sai do caminho com `regexp_extract` |
# MAGIC | `cloudFiles.schemaLocation` | onde o schema inferido fica guardado, dentro do checkpoint |
# MAGIC | `trigger(availableNow=True)` | processa o que existe e para: compatível com o Free Edition |
# MAGIC
# MAGIC Duas decisões da Bronze:
# MAGIC - `@odata.context` tem `@` e `.` no nome, o que atrapalha toda consulta. Ele é renomeado para `odata_context`,
# MAGIC   e é a **única** mudança no conteúdo: `value` fica exatamente como veio.
# MAGIC - `ano_mes` fica texto (`'202506'`, igual à pasta) e `extraido_em` vira `DATE`: é ele que decide a versão na Silver.

# COMMAND ----------

from pyspark.sql import functions as F


def carregar_bronze(landing, tabela, ckpt):
    antes = spark.table(tabela).count() if spark.catalog.tableExists(tabela) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .option("cloudFiles.partitionColumns", "ano_mes")
            .load(landing + "/")
            .select(
                F.col("ano_mes").cast("string").alias("ano_mes"),
                # extraido_em está no NOME do arquivo, e não numa pasta: partitionColumns não o enxerga
                F.to_date(F.regexp_extract(F.col("_metadata.file_path"), r"extraido_em=(\d{8})", 1),
                          "yyyyMMdd").alias("extraido_em"),
                F.col("`@odata.context`").alias("odata_context"),
                F.col("value"),
                F.current_timestamp().alias("_ingested_at"),
                F.col("_metadata.file_path").alias("_source_file"),
            )
        .writeStream
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .toTable(tabela)
    ).awaitTermination()

    r = (spark.table(tabela)
            .agg(F.count("*").alias("linhas"), F.sum(F.size("value")).alias("registros"))
            .first())
    print(tabela)
    print(f"  nesta execução:          {r.linhas - antes} linhas")
    print(f"  total na tabela:         {r.linhas} linhas (arquivos)")
    print(f"  registros (municípios):  {r.registros:,}".replace(",", "."))
    return r.linhas - antes


carregar_bronze(LANDING, TABELA, CKPT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências da Bronze
# MAGIC A Bronze tem que concordar com a landing: um arquivo, uma linha. E cada linha tem que ser do mês da pasta
# MAGIC de onde veio, sem município repetido. São as mesmas conferências da extração, agora feitas sobre a tabela.
# MAGIC Se o número de arquivos não bate com o de linhas, ou se alguma linha chega sem `extraido_em`, a célula **falha**
# MAGIC e derruba o Job.

# COMMAND ----------

na_bronze = spark.table(TABELA).count()
print(f"arquivos na landing: {len(arquivos)}   linhas na Bronze: {na_bronze}   "
      f"bate: {len(arquivos) == na_bronze}")

# um arquivo, uma linha: se não bate, o checkpoint e a tabela se desencontraram (ou um arquivo não foi lido)
if len(arquivos) != na_bronze:
    raise Exception(f"Bronze × landing não bate: {len(arquivos)} arquivo(s) na landing e {na_bronze} linha(s) na Bronze. "
                    "Confira o checkpoint (Recomeçar do zero apaga tabela e checkpoint juntos)")

# extraido_em é a versão da Silver: sem ele, o MERGE nunca atualiza nada (s.extraido_em > NULL não é verdade)
sem_versao = spark.table(TABELA).where("extraido_em IS NULL").count()
if sem_versao:
    raise Exception(f"{sem_versao} linha(s) da Bronze sem extraido_em: a Silver não conseguiria escolher a versão")

display(spark.sql(f"""
    SELECT ano_mes,
           extraido_em,
           size(value)                                               AS registros,
           size(array_distinct(transform(value, v -> v.Municipio_Ibge))) AS municipios_distintos,
           array_distinct(transform(value, v -> CAST(v.AnoMes AS STRING))) = array(ano_mes) AS mes_bate
    FROM {TABELA}
    ORDER BY ano_mes, extraido_em
"""))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC Tabela e checkpoint andam juntos: apagar só um dos dois deixa o par inconsistente (a aula 2 mostrou a Bronze
# MAGIC com o dobro de linhas). Tire o `#` das duas linhas para rodar. A landing não é apagada.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# dbutils.fs.rm(CKPT, recurse=True)