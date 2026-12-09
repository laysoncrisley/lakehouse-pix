# Entrega · Projeto final · lakehouse-pix

> Rascunho da issue de entrega (template `projeto-final.yml`). Os números são de 08/12/2026, nas tabelas **recriadas**
> depois da correção do `extraido_em`, seguindo o roteiro abaixo. O run com `extrair=sim` do segundo dia é de 09/12/2026.

## Roteiro de reexecução (antes de preencher os números)

```bash
# 1. Recriar Bronze e Silver (descomentar e rodar as células "Recomeçar do zero" dos dois notebooks)
# 2. Carga normal
databricks bundle run pipeline_pix -t dev --profile <perfil> --params inicio=202011
# 3. Prova de idempotência
databricks bundle run pipeline_pix -t dev --profile <perfil> --params extrair=nao
```

A conferência que prova que a correção do `extraido_em` valeu, e que precisa dar **0**:

```sql
SELECT count_if(extraido_em IS NULL) AS sem_versao FROM pix.silver.transacoes_municipio
```

Resultado: `sem_versao = 0`. Data da reexecução: 08/12/2026.

## Repositório

https://github.com/laysoncrisley/lakehouse-pix

## API escolhida

API Olinda do Banco Central, `Pix_DadosAbertos` › `TransacoesPixPorMunicipio`, sem chave. Valores e quantidades de Pix
pagos e recebidos, por pessoas físicas e empresas, por município e mês. Fatia: o mês (`AnoMes`).

## Pergunta de negócio

Um banco quer expandir crédito e conta PJ para fora das capitais. **Onde o Pix mostra uma economia local forte e
empresas já digitalizadas?** Respondida por `pix.gold.adocao_pj_por_uf` (adoção do Pix pelas empresas, por UF e mês)
e `pix.gold.polos_economicos` (municípios que atraem dinheiro de fora, com o ranking do interior).

## Conferências por camada

| Conferência | Resultado |
|---|---|
| landing × API: sem paginação, mês certo, sem município repetido, mês não vazio (antes de gravar cada arquivo) | 74 meses gravados, 0 falhas |
| Bronze × landing: arquivos na landing = linhas na Bronze | 150 = 150 · `bate = true` |
| Silver × Bronze: chaves distintas na Bronze = linhas na Silver | 412.163 = 412.163 · `bate = true` |
| Gold × Silver: soma de `adocao_pj_por_uf` = Silver filtrada | R$ 65.403.544.113.567,50 nas duas · `bate = true` |
| Gold × Silver: soma de `polos_economicos` = Silver filtrada (12 meses) | R$ 36.362.279.287.028,47 nas duas · `bate = true` |
| Grão da Gold: `linhas = chaves` nas duas | 1.971 = 1.971 e 5.571 = 5.571 |

## Idempotência

As duas provas vêm do run com `extrair=nao` (`databricks bundle run pipeline_pix -t dev --profile pix --params extrair=nao`):

| Onde | Esperado | Obtido |
|---|---|---|
| Bronze: "nesta execução" | 0 linhas | 0 (nenhuma versão nova da tabela no `DESCRIBE HISTORY`) |
| Silver: 2º `MERGE`, `num_affected_rows` (célula automática, `prova_idempotencia=sim`) | 0 | 0 (a célula falharia se não fosse 0) |
| Silver: 1º `MERGE` do run, no `DESCRIBE HISTORY` | inseridas 0, atualizadas 0 | inseridas 0, atualizadas 0 |
| Silver × Bronze: `bate` | `true` | `true` |
| Gold × Silver: `bate` nas duas Gold | `true` | `true` (o `assert_true` passou) |
| Grão da Gold: `linhas = chaves` nas duas | `true` | `true` |

O outro lado da idempotência: quando a fonte muda, a Silver muda junto. A Bronze guarda cada extração inteira,
então as revisões da própria fonte aparecem comparando um dia com o outro:

| Extrações comparadas (Bronze, mesmo `(mes, municipio_ibge)`) | nov/2026 | dez/2026 |
|---|---|---|
| 03/12 → 08/12: municípios com algum valor diferente | 4.870 de 5.571 (mês **fechado** revisado) | 5.571 de 5.571 |
| 08/12 → 09/12 (run de 09/12 às 09:32, `extrair=sim`) | 0 de 5.571 | 0 de 5.571 |
| São Paulo (`3550308`), `vl_pagador_pf` | R$ 94.403.849.382,25 (03/12) → R$ 94.406.966.064,17 (08/12) | R$ 8.975.845.356,88 (03/12) → R$ 28.523.973.055,24 (08/12) |

| Na Silver | Resultado |
|---|---|
| versão guardada | a mais nova com valor diferente: `extraido_em = 2026-12-08` nas 412.163 linhas (São Paulo com os valores de 08/12 acima) |
| `MERGE` do run de 09/12 (versões 5 e 6 do `DESCRIBE HISTORY`) | inseridas 0, atualizadas 0: a extração de 09/12 é mais nova, mas tem o mesmo `_hash`, então não reescreve |

O que ainda não dá para mostrar: um `update_postimage` no Change Data Feed. A Silver foi recriada em 08/12 a partir
da Bronze inteira, já com a versão mais nova de cada linha, e o run de 09/12 às 09:32 ainda pegou da API os mesmos
valores de 08/12 (às 09:39 a API já mostrava São Paulo em dez/2026 com R$ 32.397.299.868,25). A primeira revisão
entra no próximo run com `extrair=sim` em outro dia e aparece na seção 7 da Silver (`table_changes`).

## Regras de data quality

Resultado de `pix.silver.qualidade_execucoes` na última execução (412.163 linhas avaliadas):

| Regra | Ação | Linhas violadas |
|---|---|---|
| `chave_nula` | para o pipeline | 0 |
| `mes_no_futuro` | para o pipeline | 0 |
| `capitais_faltando` (só meses fechados; conta meses) | para o pipeline | 0 |
| `municipio_nao_informado` | marca a linha | 74 (a linha `N/D` de cada mês) |
| `valor_negativo` | marca a linha | 0 |
| `pessoas_maior_que_transacoes` | marca a linha | 0 |
| `codigo_fora_da_uf` | marca a linha | 0 |
| `sem_movimento` | marca a linha | 0 |

Decisão de escopo, com contagem (seção 6 da Silver):

| Decisão | Linhas |
|---|---|
| mês corrente (parcial) mantido na Silver | 5.572 |
| linha N/D (`municipio_ibge = 0`) mantida e marcada | 74 |
| linhas marcadas por alguma regra de DQ | 74 |
| linhas limpas | 412.089 |
| total | 412.163 |

## Job

Job `pipeline_pix` no bundle (`databricks.yml` + `resources/pipeline_pix.job.yml`): três tasks, `bronze → silver → gold`
(uma fonte só, por isso três e não cinco), com parâmetros de Job (`inicio`, `fim`, `extrair`) e de task
(`prova_idempotencia` na `silver`).

Print do run com todas as tasks verdes:

![Run do Job pipeline_pix](job_run.png)

`DESCRIBE HISTORY` da Silver: o `MERGE` do run com `extrair=nao` (versão 3), com 0 linhas inseridas e 0 atualizadas:

![Idempotência da Silver](silver_idempotencia.png)

## Onde travou

Na versão. Conferindo os números depois do primeiro run do Job, a coluna `extraido_em` estava **nula em todas as linhas**
da Bronze e da Silver. O caminho do arquivo é `ano_mes=AAAAMM/extraido_em=AAAAMMDD.json`: `ano_mes=` é pasta, mas
`extraido_em=` é parte do **nome do arquivo**, e o `cloudFiles.partitionColumns` só transforma pasta em coluna.

Consequência: o `MERGE` compara `s.extraido_em > t.extraido_em`, e com nulo isso nunca é verdade. Nenhuma revisão
entrava. Dezembro ficou na extração de 03/12 (R$ 112,6 bi pagos por pessoas físicas) enquanto a de 06/12 já trazia
R$ 274,1 bi. A Gold não foi afetada, porque usa só meses fechados e novembro veio igual nas duas extrações. E o
"2º `MERGE` = 0" estava certo, mas por um motivo errado: nem o 1º atualizava.

Correção: `extraido_em` agora sai de `_metadata.file_path` com `regexp_extract`, e a Bronze **para** se alguma linha
chegar sem ele. Para corrigir o que já estava gravado, a Bronze foi apagada junto com o checkpoint, a Silver foi
apagada, e as duas foram recarregadas a partir da landing. A landing **não** foi apagada: os arquivos já tinham a data
certa no nome, só a leitura estava errada.

### Como recriar

Os comandos estão comentados no fim de cada notebook, na seção "Recomeçar do zero". Tabela e checkpoint da Bronze andam
juntos: apagar só um dos dois deixa o par inconsistente.

```python
# bronze_ingestao.py
spark.sql(f"DROP TABLE IF EXISTS {TABELA}")      # pix.bronze.municipio_raw
dbutils.fs.rm(CKPT, recurse=True)                # /Volumes/pix/bronze/checkpoints/pix/municipio

# 03_silver.py
spark.sql(f"DROP TABLE IF EXISTS {SILVER}")      # pix.silver.transacoes_municipio
spark.sql(f"DROP TABLE IF EXISTS {QUALIDADE}")   # pix.silver.qualidade_execucoes
```

Depois, uma carga com `inicio=202011` relê a landing inteira e reconstrói Bronze, Silver e Gold.

## Antes de enviar

O GitHub mostra a `main` por padrão, e é ela que o corretor abre. Toda a entrega está na `ajustes-entrega` até o merge.

- [x] `git push` dos commits novos da `ajustes-entrega` (o Pull Request #1 se atualiza sozinho);
- [x] salvar `docs/job_run.png` (tela do run com as 3 tasks verdes, **sem a URL do workspace aparecendo**);
- [x] salvar `docs/silver_idempotencia.png` (`DESCRIBE HISTORY` da Silver com o `MERGE` do run `extrair=nao`: 0 inseridas, 0 atualizadas);
- [ ] revisar o Pull Request #1 (`ajustes-entrega` → `main`, já aberto no GitHub) e fazer o merge;
- [ ] conferir que a `main` mostra o README novo e as pastas `resources/` e `docs/`;
- [ ] criar a tag `v1.0-entrega` na `main`: `git checkout main && git pull && git tag v1.0-entrega && git push origin v1.0-entrega`;
- [ ] no formulário da issue, usar o link da tag: `https://github.com/laysoncrisley/lakehouse-pix/tree/v1.0-entrega`.
