# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold · da Silver para as respostas
# MAGIC
# MAGIC **Lakehouse Pix · passo 5**
# MAGIC
# MAGIC > **A pergunta de negócio:** um banco quer expandir crédito e conta PJ para fora das capitais.
# MAGIC > **Onde o Pix mostra uma economia local forte e empresas já digitalizadas?**
# MAGIC
# MAGIC | Gold | Pergunta | Grão |
# MAGIC |---|---|---|
# MAGIC | `pix.gold.adocao_pj_por_uf` | Em que estados as empresas já usam o Pix, e isso está crescendo? | 1 linha por UF e mês |
# MAGIC | `pix.gold.polos_economicos` | Quais municípios atraem dinheiro de fora, e quais deles estão no interior? | 1 linha por município, nos últimos 12 meses fechados |
# MAGIC
# MAGIC ## Os dois filtros de toda Gold
# MAGIC
# MAGIC | Filtro | Por quê |
# MAGIC |---|---|
# MAGIC | `mes < mês corrente` | o mês corrente é **parcial**: em 03/12/2026, dezembro tinha R$ 303 bi contra R$ 3,26 tri de novembro. Sem esse filtro, todo gráfico mostra uma "queda de 90%" que não existe |
# MAGIC | `size(dq_alertas) = 0` | só linhas limpas. Hoje isso tira a linha `N/D` (sem município) de cada mês: a pergunta é sobre municípios |
# MAGIC
# MAGIC **Regra:** `CREATE OR REPLACE`. A Gold é pequena e derivada: recalcular inteira é barato, e o Delta guarda as versões.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS pix.gold;
# MAGIC
# MAGIC -- a base comum das duas Gold: meses fechados, linhas limpas. Uma view temporária, para os filtros morarem em um lugar só
# MAGIC CREATE OR REPLACE TEMPORARY VIEW silver_fechada AS
# MAGIC SELECT *
# MAGIC FROM pix.silver.transacoes_municipio
# MAGIC WHERE mes < date_trunc('MONTH', from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo'))
# MAGIC   AND size(dq_alertas) = 0;
# MAGIC
# MAGIC SELECT count(*) AS linhas, count(DISTINCT mes) AS meses_fechados, min(mes) AS primeiro, max(mes) AS ultimo
# MAGIC FROM silver_fechada;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Adoção do Pix pelas empresas, por UF e mês
# MAGIC
# MAGIC Toda transação aparece **duas vezes** na Silver: como paga, no município de quem pagou, e como recebida, no de
# MAGIC quem recebeu. Por isso as participações são calculadas **dentro de um lado só**, nunca somando pago com recebido.
# MAGIC
# MAGIC | Coluna | O que mede |
# MAGIC |---|---|
# MAGIC | `pct_recebido_pj` | das entradas de Pix na UF, quanto foi para **empresas**: o Pix como meio de pagamento no comércio |
# MAGIC | `pct_pago_pj` | das saídas, quanto foi pago **por empresas**: fornecedores, salários, impostos |
# MAGIC | `empresas_recebedoras` | soma das empresas distintas por município. Uma empresa com operação em dois municípios conta duas vezes: é um indicador de alcance, e não um censo |
# MAGIC | `crescimento_12m_pct` | valor recebido por empresas contra o mesmo mês do ano anterior: tira a sazonalidade (dezembro sempre é maior) |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE pix.gold.adocao_pj_por_uf
# MAGIC COMMENT 'Adoção do Pix por empresas, por UF e mês fechado. Participações calculadas dentro de um lado (pago ou recebido), nunca somando os dois. Origem: pix.silver.transacoes_municipio, meses fechados, linhas sem dq_alertas'
# MAGIC AS
# MAGIC WITH por_uf AS (
# MAGIC   SELECT mes,
# MAGIC          uf,
# MAGIC          regiao,
# MAGIC          sum(vl_recebedor_pf + vl_recebedor_pj)  AS vl_recebido,
# MAGIC          sum(vl_recebedor_pj)                    AS vl_recebido_pj,
# MAGIC          sum(vl_pagador_pf + vl_pagador_pj)      AS vl_pago,
# MAGIC          sum(vl_pagador_pj)                      AS vl_pago_pj,
# MAGIC          sum(qt_recebedor_pj)                    AS transacoes_recebidas_pj,
# MAGIC          sum(qt_pes_recebedor_pj)                AS empresas_recebedoras,
# MAGIC          sum(qt_pes_pagador_pj)                  AS empresas_pagadoras,
# MAGIC          count(*)                                AS municipios
# MAGIC   FROM silver_fechada
# MAGIC   GROUP BY mes, uf, regiao
# MAGIC )
# MAGIC SELECT p.mes,
# MAGIC        p.uf,
# MAGIC        p.regiao,
# MAGIC        p.municipios,
# MAGIC        p.vl_recebido,
# MAGIC        p.vl_recebido_pj,
# MAGIC        round(100 * try_divide(p.vl_recebido_pj, p.vl_recebido), 2)  AS pct_recebido_pj,
# MAGIC        p.vl_pago,
# MAGIC        p.vl_pago_pj,
# MAGIC        round(100 * try_divide(p.vl_pago_pj, p.vl_pago), 2)          AS pct_pago_pj,
# MAGIC        p.transacoes_recebidas_pj,
# MAGIC        p.empresas_recebedoras,
# MAGIC        p.empresas_pagadoras,
# MAGIC        -- o mês de comparação é casado pela data (add_months), e não pela posição: lag(…, 12) conta linhas, e um mês
# MAGIC        -- faltando numa UF desalinharia a comparação sem avisar. Aqui, mês faltando dá nulo
# MAGIC        round(100 * (try_divide(p.vl_recebido_pj, a.vl_recebido_pj) - 1), 1) AS crescimento_12m_pct
# MAGIC FROM por_uf p
# MAGIC LEFT JOIN por_uf a
# MAGIC   ON a.uf = p.uf
# MAGIC  AND a.mes = add_months(p.mes, -12)
# MAGIC ORDER BY p.uf, p.mes;
# MAGIC
# MAGIC ALTER TABLE pix.gold.adocao_pj_por_uf ALTER COLUMN pct_recebido_pj     COMMENT 'Percentual das entradas de Pix na UF que foi para empresas';
# MAGIC ALTER TABLE pix.gold.adocao_pj_por_uf ALTER COLUMN pct_pago_pj         COMMENT 'Percentual das saídas de Pix da UF pago por empresas';
# MAGIC ALTER TABLE pix.gold.adocao_pj_por_uf ALTER COLUMN empresas_recebedoras COMMENT 'Soma, por município, das empresas distintas que receberam. Empresa em 2 municípios conta 2 vezes';
# MAGIC ALTER TABLE pix.gold.adocao_pj_por_uf ALTER COLUMN crescimento_12m_pct COMMENT 'Variação do valor recebido por empresas contra o mesmo mês do ano anterior (casado por add_months). Nulo nos 12 primeiros meses ou se o mês de comparação faltar';

# COMMAND ----------

# MAGIC %md
# MAGIC ### A leitura: o último mês fechado, por UF

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT uf, regiao, pct_recebido_pj, pct_pago_pj, empresas_recebedoras, crescimento_12m_pct,
# MAGIC        round(vl_recebido_pj / 1e9, 1) AS recebido_pj_bi
# MAGIC FROM pix.gold.adocao_pj_por_uf
# MAGIC WHERE mes = (SELECT max(mes) FROM pix.gold.adocao_pj_por_uf)
# MAGIC ORDER BY pct_recebido_pj DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Polos econômicos: quem atrai dinheiro de fora
# MAGIC
# MAGIC Para cada município, nos **últimos 12 meses fechados**:
# MAGIC
# MAGIC | Coluna | O que mede |
# MAGIC |---|---|
# MAGIC | `saldo` | recebido menos pago. **Positivo:** entra mais Pix do que sai, sinal de um polo que vende para a região |
# MAGIC | `indice_atracao` | recebido ÷ pago. 1,30 = para cada R$ 1 que sai, entram R$ 1,30. Compara município grande com pequeno |
# MAGIC | `pessoas_pagadoras_mes` | média de pessoas físicas distintas que pagaram por mês: o **porte** da cidade (a API não traz população) |
# MAGIC | `concentracao` | valor recebido por empresa, dividido pela mediana das cidades candidatas. Alto = poucas empresas recebem quase tudo |
# MAGIC | `situacao_ranking` | `capital`, `porte pequeno`, `concentrado` ou `ranqueado`: **por que** a cidade está ou não no ranking |
# MAGIC | `posicao_interior` | ranking por `indice_atracao` só entre as `ranqueado`: a lista que o banco quer |
# MAGIC
# MAGIC ### Como o ranking chegou a esta forma (olhando o dado)
# MAGIC A 1ª versão cortava por valor (R$ 100 mi recebidos em 12 meses), um palpite. O top 15 saiu com cidades de **900 a
# MAGIC 10 mil pessoas pagando por mês** (Jenipapo dos Vieiras/MA com índice 2,7) e com **Osasco** (608 mil pessoas, R$ 499 bi
# MAGIC recebidos: sede de um grande banco). Nenhuma das duas coisas é polo regional: na cidade pequena, uma empresa grande
# MAGIC (usina, frigorífico, cooperativa) puxa o índice; em Osasco, o Pix que entra é do banco. Duas regras, escritas a
# MAGIC partir disso:
# MAGIC
# MAGIC | Regra | Corte | Fica fora do ranking como |
# MAGIC |---|---|---|
# MAGIC | porte | menos de **50 mil** pessoas pagando por mês (cidade média para cima) | `porte pequeno` |
# MAGIC | concentração | valor por empresa recebedora acima de **3 vezes** a mediana das candidatas | `concentrado` |
# MAGIC
# MAGIC Quem sai do ranking **continua na tabela**, com o motivo em `situacao_ranking`: a decisão fica visível, e não escondida.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE pix.gold.polos_economicos
# MAGIC COMMENT 'Saldo de Pix (recebido - pago) por município nos últimos 12 meses fechados. posicao_interior ranqueia por indice_atracao só cidades fora das capitais, com pelo menos 50 mil pessoas pagando por mês e sem concentração em poucas empresas (situacao_ranking diz o motivo de quem ficou fora). Origem: pix.silver.transacoes_municipio, meses fechados, linhas sem dq_alertas'
# MAGIC AS
# MAGIC WITH janela AS (
# MAGIC   SELECT *
# MAGIC   FROM silver_fechada
# MAGIC   WHERE mes > add_months((SELECT max(mes) FROM silver_fechada), -12)
# MAGIC ),
# MAGIC por_municipio AS (
# MAGIC   SELECT municipio_ibge,
# MAGIC          municipio,
# MAGIC          uf,
# MAGIC          regiao,
# MAGIC          capital,
# MAGIC          min(mes)                                AS periodo_inicio,
# MAGIC          max(mes)                                AS periodo_fim,
# MAGIC          count(*)                                AS meses,
# MAGIC          sum(vl_recebedor_pf + vl_recebedor_pj)  AS vl_recebido,
# MAGIC          sum(vl_pagador_pf + vl_pagador_pj)      AS vl_pago,
# MAGIC          sum(vl_recebedor_pj)                    AS vl_recebido_pj,
# MAGIC          round(avg(qt_pes_pagador_pf))           AS pessoas_pagadoras_mes,
# MAGIC          round(avg(qt_pes_recebedor_pj))         AS empresas_recebedoras_mes,
# MAGIC          try_divide(sum(vl_recebedor_pj), sum(qt_pes_recebedor_pj)) AS vl_por_empresa_mes
# MAGIC   FROM janela
# MAGIC   GROUP BY ALL
# MAGIC ),
# MAGIC referencia AS (
# MAGIC   -- a mediana é das cidades candidatas (interior, porte médio para cima), e não do Brasil inteiro
# MAGIC   SELECT median(vl_por_empresa_mes) AS mediana_por_empresa
# MAGIC   FROM por_municipio
# MAGIC   WHERE NOT capital AND pessoas_pagadoras_mes >= 50000
# MAGIC ),
# MAGIC classificado AS (
# MAGIC   SELECT p.*,
# MAGIC          p.vl_recebido - p.vl_pago                                       AS saldo,
# MAGIC          round(try_divide(p.vl_recebido, p.vl_pago), 3)                  AS indice_atracao,
# MAGIC          round(100 * try_divide(p.vl_recebido_pj, p.vl_recebido), 1)     AS pct_recebido_pj,
# MAGIC          round(try_divide(p.vl_por_empresa_mes, r.mediana_por_empresa), 1) AS concentracao,
# MAGIC          CASE WHEN p.capital                                                    THEN 'capital'
# MAGIC               WHEN p.pessoas_pagadoras_mes < 50000                              THEN 'porte pequeno'
# MAGIC               WHEN try_divide(p.vl_por_empresa_mes, r.mediana_por_empresa) > 3  THEN 'concentrado'
# MAGIC               ELSE 'ranqueado'
# MAGIC          END                                                             AS situacao_ranking
# MAGIC   FROM por_municipio p
# MAGIC   CROSS JOIN referencia r
# MAGIC )
# MAGIC SELECT *,
# MAGIC        CASE WHEN situacao_ranking = 'ranqueado'
# MAGIC             THEN row_number() OVER (PARTITION BY situacao_ranking ORDER BY indice_atracao DESC)
# MAGIC        END AS posicao_interior
# MAGIC FROM classificado
# MAGIC ORDER BY posicao_interior NULLS LAST, saldo DESC;
# MAGIC
# MAGIC ALTER TABLE pix.gold.polos_economicos ALTER COLUMN saldo                 COMMENT 'Recebido - pago nos 12 meses. Positivo = entra mais Pix do que sai';
# MAGIC ALTER TABLE pix.gold.polos_economicos ALTER COLUMN indice_atracao        COMMENT 'Recebido / pago. Acima de 1 = polo que atrai dinheiro';
# MAGIC ALTER TABLE pix.gold.polos_economicos ALTER COLUMN pessoas_pagadoras_mes COMMENT 'Média mensal de pessoas físicas distintas que pagaram: o porte da cidade';
# MAGIC ALTER TABLE pix.gold.polos_economicos ALTER COLUMN concentracao          COMMENT 'Valor recebido por empresa / mediana das cidades candidatas. Acima de 3 = concentrado em poucas empresas';
# MAGIC ALTER TABLE pix.gold.polos_economicos ALTER COLUMN situacao_ranking      COMMENT 'capital, porte pequeno (< 50 mil pessoas pagando/mês), concentrado (concentracao > 3) ou ranqueado';
# MAGIC ALTER TABLE pix.gold.polos_economicos ALTER COLUMN posicao_interior      COMMENT 'Ranking por indice_atracao entre as cidades ranqueadas. Nulo = fora do ranking, ver situacao_ranking';

# COMMAND ----------

# MAGIC %md
# MAGIC ### A leitura: os 15 maiores polos do interior, e quem ficou de fora

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT posicao_interior, municipio, uf, regiao, indice_atracao, pessoas_pagadoras_mes, concentracao,
# MAGIC        pct_recebido_pj,
# MAGIC        round(vl_recebido / 1e9, 2) AS recebido_bi,
# MAGIC        round(saldo / 1e9, 2)       AS saldo_bi
# MAGIC FROM pix.gold.polos_economicos
# MAGIC WHERE posicao_interior <= 15
# MAGIC ORDER BY posicao_interior;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- quantas cidades cada regra tirou do ranking, e quem são as concentradas (o caso Osasco)
# MAGIC SELECT situacao_ranking, count(*) AS cidades,
# MAGIC        array_join(slice(array_sort(collect_list(CASE WHEN situacao_ranking = 'concentrado'
# MAGIC                                                    THEN municipio || '/' || uf END)), 1, 10), ', ') AS exemplos
# MAGIC FROM pix.gold.polos_economicos
# MAGIC GROUP BY situacao_ranking
# MAGIC ORDER BY cidades DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Conferências: a Gold contra a Silver
# MAGIC Cada Gold tem que somar o mesmo que a Silver com os **mesmos filtros**. Se uma consulta perder ou duplicar
# MAGIC linha no caminho (um `GROUP BY` com coluna a mais, um filtro esquecido), a soma denuncia.
# MAGIC
# MAGIC As duas primeiras consultas **mostram** a conta. A terceira, com `assert_true`, **derruba o Job** se a soma ou o
# MAGIC grão não baterem: a conferência agora derruba o Job, e não fica só um `bate = false` numa execução verde.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'adocao_pj_por_uf' AS gold,
# MAGIC        (SELECT sum(vl_recebedor_pj) FROM silver_fechada)             AS na_silver,
# MAGIC        (SELECT sum(vl_recebido_pj) FROM pix.gold.adocao_pj_por_uf)   AS na_gold,
# MAGIC        (SELECT sum(vl_recebedor_pj) FROM silver_fechada)
# MAGIC          = (SELECT sum(vl_recebido_pj) FROM pix.gold.adocao_pj_por_uf) AS bate
# MAGIC UNION ALL
# MAGIC SELECT 'polos_economicos',
# MAGIC        (SELECT sum(vl_recebedor_pf + vl_recebedor_pj) FROM silver_fechada
# MAGIC          WHERE mes > add_months((SELECT max(mes) FROM silver_fechada), -12)),
# MAGIC        (SELECT sum(vl_recebido) FROM pix.gold.polos_economicos),
# MAGIC        (SELECT sum(vl_recebedor_pf + vl_recebedor_pj) FROM silver_fechada
# MAGIC          WHERE mes > add_months((SELECT max(mes) FROM silver_fechada), -12))
# MAGIC          = (SELECT sum(vl_recebido) FROM pix.gold.polos_economicos);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- o grão de cada Gold: nenhuma chave repetida
# MAGIC SELECT 'adocao_pj_por_uf' AS gold, count(*) AS linhas, count(DISTINCT uf, mes) AS chaves FROM pix.gold.adocao_pj_por_uf
# MAGIC UNION ALL
# MAGIC SELECT 'polos_economicos', count(*), count(DISTINCT municipio_ibge) FROM pix.gold.polos_economicos;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- as mesmas conferências, agora com dente: assert_true falha a célula (e o Job) quando a condição é falsa
# MAGIC SELECT
# MAGIC   assert_true(
# MAGIC     (SELECT sum(vl_recebedor_pj) FROM silver_fechada)
# MAGIC       = (SELECT sum(vl_recebido_pj) FROM pix.gold.adocao_pj_por_uf),
# MAGIC     'Gold adocao_pj_por_uf não bate com a Silver: a soma de vl_recebido_pj é diferente da Silver filtrada'
# MAGIC   ) AS soma_adocao_pj_por_uf,
# MAGIC   assert_true(
# MAGIC     (SELECT sum(vl_recebedor_pf + vl_recebedor_pj) FROM silver_fechada
# MAGIC       WHERE mes > add_months((SELECT max(mes) FROM silver_fechada), -12))
# MAGIC       = (SELECT sum(vl_recebido) FROM pix.gold.polos_economicos),
# MAGIC     'Gold polos_economicos não bate com a Silver: a soma de vl_recebido é diferente da Silver filtrada nos 12 meses'
# MAGIC   ) AS soma_polos_economicos,
# MAGIC   assert_true(
# MAGIC     (SELECT count(*) = count(DISTINCT uf, mes) FROM pix.gold.adocao_pj_por_uf),
# MAGIC     'Gold adocao_pj_por_uf com chave repetida: linhas <> chaves (uf, mes)'
# MAGIC   ) AS grao_adocao_pj_por_uf,
# MAGIC   assert_true(
# MAGIC     (SELECT count(*) = count(DISTINCT municipio_ibge) FROM pix.gold.polos_economicos),
# MAGIC     'Gold polos_economicos com chave repetida: linhas <> chaves (municipio_ibge)'
# MAGIC   ) AS grao_polos_economicos;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- crescimento_12m_pct: a conta por add_months (a da tabela) contra a antiga, por lag(…, 12).
# MAGIC -- Sem mês faltando, as duas são idênticas: diferentes = 0. Se der mais, alguma UF tem buraco na série,
# MAGIC -- e é a conta por lag que está errada nessas linhas
# MAGIC WITH antiga AS (
# MAGIC   SELECT mes, uf,
# MAGIC          round(100 * (try_divide(vl_recebido_pj,
# MAGIC                       lag(vl_recebido_pj, 12) OVER (PARTITION BY uf ORDER BY mes)) - 1), 1) AS crescimento_lag
# MAGIC   FROM pix.gold.adocao_pj_por_uf
# MAGIC )
# MAGIC SELECT count(*)                                                       AS linhas,
# MAGIC        count_if(NOT (g.crescimento_12m_pct <=> a.crescimento_lag))   AS diferentes,
# MAGIC        count_if(NOT (g.crescimento_12m_pct <=> a.crescimento_lag)) = 0 AS identicas
# MAGIC FROM pix.gold.adocao_pj_por_uf g
# MAGIC JOIN antiga a USING (mes, uf);