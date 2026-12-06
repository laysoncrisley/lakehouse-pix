# Entrega · Projeto final · lakehouse-pix

> Rascunho da issue de entrega (template `projeto-final.yml`). Os campos `<preencher>` dependem de execução no workspace.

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
| landing × API: sem paginação, mês certo, sem município repetido, mês não vazio (antes de gravar cada arquivo) | `<preencher>` meses gravados, 0 falhas |
| Bronze × landing: arquivos na landing = linhas na Bronze | `<preencher>` = `<preencher>` · `bate = true` |
| Silver × Bronze: chaves distintas na Bronze = linhas na Silver | `<preencher>` = `<preencher>` · `bate = true` |
| Gold × Silver: soma de `adocao_pj_por_uf` = Silver filtrada | `bate = <preencher>` |
| Gold × Silver: soma de `polos_economicos` = Silver filtrada (12 meses) | `bate = <preencher>` |
| Grão da Gold: `linhas = chaves` nas duas | `<preencher>` |

## Idempotência

As duas provas vêm do run com `extrair=nao` (`databricks bundle run pipeline_pix -t dev --profile <perfil> --params extrair=nao`):

| Onde | Esperado | Obtido |
|---|---|---|
| Bronze: "nesta execução" | 0 linhas | `<preencher>` |
| Silver: 2º `MERGE`, `num_affected_rows` (célula automática, `prova_idempotencia=sim`) | 0 | `<preencher>` |
| Silver × Bronze: `bate` | `true` | `<preencher>` |
| Gold × Silver: `bate` nas duas Gold | `true` | `<preencher>` |
| Grão da Gold: `linhas = chaves` nas duas | `true` | `<preencher>` |

## Regras de data quality

Resultado de `pix.silver.qualidade_execucoes` na última execução (`linhas_avaliadas = <preencher>`):

| Regra | Ação | Linhas violadas |
|---|---|---|
| `chave_nula` | para o pipeline | `<preencher>` |
| `mes_no_futuro` | para o pipeline | `<preencher>` |
| `capitais_faltando` (só meses fechados; conta meses) | para o pipeline | `<preencher>` |
| `municipio_nao_informado` | marca a linha | `<preencher>` |
| `valor_negativo` | marca a linha | `<preencher>` |
| `pessoas_maior_que_transacoes` | marca a linha | `<preencher>` |
| `codigo_fora_da_uf` | marca a linha | `<preencher>` |
| `sem_movimento` | marca a linha | `<preencher>` |

Decisão de escopo, com contagem (seção 6 da Silver):

| Decisão | Linhas |
|---|---|
| mês corrente (parcial) mantido na Silver | `<preencher>` |
| linha N/D (`municipio_ibge = 0`) mantida e marcada | `<preencher>` |
| linhas marcadas por alguma regra de DQ | `<preencher>` |
| linhas limpas | `<preencher>` |
| total | `<preencher>` |

## Job

Job `pipeline_pix` no bundle (`databricks.yml` + `resources/pipeline_pix.job.yml`): três tasks, `bronze → silver → gold`
(uma fonte só, por isso três e não cinco), com parâmetros de Job (`inicio`, `fim`, `extrair`) e de task
(`prova_idempotencia` na `silver`).

Print do run com todas as tasks verdes:

![Run do Job pipeline_pix](job_run.png)

Link do run: `<preencher>`

## Onde travou

`<preencher, ou "não travou">`
