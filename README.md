# lakehouse-pix

Pipeline medalhão (Bronze → Silver → Gold) no **Databricks Free Edition** com as transações Pix por município,
da API de dados abertos do Banco Central, para responder **onde, fora das capitais, há economia local forte e
empresas já digitalizadas**.

Projeto final do curso **Lakehouse Sísmico em 4 Aulas**.

Resumo visual, com os gráficos e as conferências: **https://laysoncrisley.github.io/lakehouse-pix/**

## Requisitos da entrega · onde conferir

| # | Requisito | Onde conferir |
|---|---|---|
| 1 | Catálogo próprio, schemas e volume `landing` | [`bronze_ingestao.py`](notebooks/bronze_ingestao.py) (primeira célula SQL) |
| 2 | Extração conferida contra a API | [`bronze_ingestao.py`](notebooks/bronze_ingestao.py) §3 + [`docs/ENTREGA.md`](docs/ENTREGA.md) |
| 3 | Bronze parametrizada | widgets `inicio`/`fim`/`extrair` + [`resources/pipeline_pix.job.yml`](resources/pipeline_pix.job.yml) |
| 4 | Silver com contrato + `MERGE` com versão, 2º `MERGE` = 0 | [`03_silver.py`](notebooks/03_silver.py) §0 e §5 + print [`docs/silver_idempotencia.png`](docs/silver_idempotencia.png) |
| 5 | Data quality | [`03_silver.py`](notebooks/03_silver.py) §4 + tabela `pix.silver.qualidade_execucoes` |
| 6 | Gold com conferência | [`04_gold.py`](notebooks/04_gold.py) §3 (com `assert_true`) |
| 7 | Repositório com commits ao longo do trabalho | histórico + tag `v1.0-entrega` |
| 8 | Job no bundle | [`databricks.yml`](databricks.yml) + [`resources/`](resources/) + print [`docs/job_run.png`](docs/job_run.png) |
| 9 | README | este arquivo |
| 10 | Chave de API | não se aplica: API sem chave, e o repositório não tem host nem token |

---

## 1 · A API

| | |
|---|---|
| **Serviço** | API Olinda do Banco Central, `Pix_DadosAbertos` |
| **Recurso** | `TransacoesPixPorMunicipio`: valores e quantidades de Pix pagos e recebidos, por pessoas físicas e empresas, por município e mês |
| **Autenticação** | nenhuma: a API é aberta, sem chave |
| **Endpoint** | `https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/TransacoesPixPorMunicipio(DataBase=@DataBase)?@DataBase='202506'&$filter=AnoMes eq 202506&$format=json` |

### O contrato da API, descoberto no teste

| Comportamento | Consequência no código |
|---|---|
| `DataBase` = "deste mês **em diante**", e não "este mês" | o pedido usa `DataBase` **e** `$filter=AnoMes eq AAAAMM`: um mês por chamada |
| não há contagem total (`@odata.count` volta vazio) | a conferência é sobre o que veio: mês certo, município sem repetição, mês não vazio |
| o mês corrente já aparece, parcial, e muda ao longo do mês | o arquivo leva a **data da extração** no caminho: cada dia gera uma versão nova, e a Silver fica com a mais nova |
| de 5.571 para 5.572 municípios em out/2025 | nenhum número fixo de municípios vira regra: só um aviso |

## 2 · A pergunta de negócio

> Um banco quer expandir crédito e conta PJ para **fora das capitais**.
> **Onde o Pix mostra uma economia local forte e empresas já digitalizadas?**

| Gold | Pergunta |
|---|---|
| `pix.gold.adocao_pj_por_uf` | Em que estados as empresas já usam o Pix, e isso está crescendo? |
| `pix.gold.polos_economicos` | Quais municípios atraem dinheiro de fora, e quais deles estão no interior? |

## 3 · Desenho das camadas

```mermaid
flowchart LR
    API["API Olinda / BCB<br/>TransacoesPixPorMunicipio"]
    LND[("landing (volume)<br/>/Volumes/pix/bronze/landing/pix/municipio<br/>ano_mes=AAAAMM/extraido_em=AAAAMMDD.json")]
    BRZ["pix.bronze.municipio_raw"]
    SLV["pix.silver.transacoes_municipio"]
    DQ["pix.silver.qualidade_execucoes"]
    G1["pix.gold.adocao_pj_por_uf"]
    G2["pix.gold.polos_economicos"]

    API -->|"extração conferida<br/>(bronze_ingestao)"| LND
    LND -->|"Auto Loader"| BRZ
    BRZ -->|"explode, tipos, DQ, MERGE<br/>(03_silver)"| SLV
    BRZ -.->|"resultado das regras"| DQ
    SLV -->|"CREATE OR REPLACE<br/>(04_gold)"| G1
    SLV --> G2
```

| Camada | Tabela | Grão | O que faz | Notebook |
|---|---|---|---|---|
| Landing | volume `pix.bronze.landing` | 1 arquivo = 1 mês numa data de extração | guarda a resposta da API byte a byte, só depois de conferida | `bronze_ingestao.py` |
| Bronze | `pix.bronze.municipio_raw` | 1 linha = 1 arquivo da landing | Auto Loader (`availableNow`): lê só arquivo novo. O conteúdo fica como veio; só `@odata.context` é renomeado | `bronze_ingestao.py` |
| Silver | `pix.silver.transacoes_municipio` | 1 linha = 1 município num mês | explode o array, tipa, aplica data quality e faz `MERGE` pela chave, na extração mais nova | `03_silver.py` |
| Silver | `pix.silver.qualidade_execucoes` | 1 linha = 1 regra numa execução | histórico das violações de cada regra de qualidade | `03_silver.py` |
| Gold | `pix.gold.adocao_pj_por_uf` | 1 linha = 1 UF num mês fechado | participação das empresas no Pix pago e recebido, e o crescimento contra o mesmo mês do ano anterior | `04_gold.py` |
| Gold | `pix.gold.polos_economicos` | 1 linha = 1 município, nos últimos 12 meses fechados | saldo e índice de atração (recebido ÷ pago) e o ranking dos polos do interior | `04_gold.py` |

O Job `pipeline_pix` (em [resources/pipeline_pix.job.yml](resources/pipeline_pix.job.yml)) roda as três tasks em
sequência: `bronze → silver → gold`. É uma fonte só, então são três tasks.

## 4 · Decisões

**Fatia: o mês.** A API é consultada um mês (`AnoMes`) por chamada. Cada mês vira um arquivo por data de extração
(`ano_mes=AAAAMM/extraido_em=AAAAMMDD.json`): reextrair o mesmo mês noutro dia não sobrescreve nada, gera uma versão nova.

**Grão da Silver: um município num mês.** O array `value` de cada arquivo da Bronze (uns 5.570 municípios) vira uma linha
por município.

**Chave: `(mes, municipio_ibge)`.** Todo mês a API manda uma linha sem município (`N/D` / `NAO INFORMADO`, códigos nulos).
É Pix de verdade, que o Banco Central não atribuiu a nenhum município, então a linha **fica**, com a chave substituta
`municipio_ibge = 0` e a marca `municipio_nao_informado`. Na 1ª execução, a regra `chave_nula` pegou exatamente essas
74 linhas, uma por mês.

**Versão: `extraido_em`.** A API não tem campo de última atualização, então a data da extração é a versão. Ela vem do
**nome do arquivo** (`extraido_em=AAAAMMDD.json`), e a Bronze para se alguma linha chegar sem ela. O `MERGE`
só atualiza quando a extração é mais nova **e** o `_hash` (sha2 dos valores de negócio) mudou. Assim, reextrair um mês
fechado não reescreve 5.572 linhas iguais, e o 2º `MERGE` afeta zero linhas.

**Escopo: tudo fica na Silver.** Inclusive o mês corrente, que é parcial, e a linha `N/D`. A Silver é o registro do que
a fonte disse. Quem filtra é a Gold: só meses fechados e só linhas sem alerta de qualidade.

**Tipos: dinheiro em `DECIMAL(18,2)`, nunca `DOUBLE`.** Soma de `DOUBLE` erra centavo. Quantidades em `BIGINT`, o mês
como `DATE` (primeiro dia do mês).

**Data quality: regras que marcam e regras que param.** Cada regra saiu de olhar o dado. As que **marcam** gravam o nome
em `dq_alertas` e a linha fica; as que **param** derrubam o pipeline antes do `MERGE`, porque deixariam a Silver errada
para todo mundo.

| Regra | O que verifica | Decisão | Por quê |
|---|---|---|---|
| `chave_nula` | `mes` ou `municipio_ibge` nulo | **para o pipeline** | sem chave não há `MERGE` possível |
| `mes_no_futuro` | mês depois do corrente | **para o pipeline** | é erro da fonte ou do código |
| `capitais_faltando` | as 27 capitais em todo mês **fechado** | **para o pipeline** | se falta uma, a extração veio incompleta. O mês corrente fica de fora: é parcial, e uma capital ainda ausente no dia 1 não é erro |
| `municipio_nao_informado` | a linha `N/D` (`municipio_ibge = 0`) | marca a linha | é dinheiro de verdade; a pergunta é sobre municípios, então a Gold tira |
| `valor_negativo` | algum valor ou quantidade < 0 | marca a linha | transação liquidada não é negativa |
| `pessoas_maior_que_transacoes` | `qt_pes_*` maior que o número de transações do mesmo tipo | marca a linha | pessoas distintas não passam do número de transações |
| `codigo_fora_da_uf` | os 2 primeiros dígitos do código IBGE não são a UF | marca a linha | município na UF errada ou código inválido |
| `sem_movimento` | valor zero nos quatro sentidos | marca a linha | possível, mas suspeito |

Cada execução grava o resultado em `pix.silver.qualidade_execucoes`.

**Gold: dois filtros comuns e um ranking com regras escritas.**

| Filtro | Por quê |
|---|---|
| `mes < mês corrente` | o mês corrente é parcial: em 03/12/2026, dezembro tinha R$ 303 bi contra R$ 3,26 tri de novembro. Sem o filtro, todo gráfico mostra uma "queda de 90%" que não existe |
| `size(dq_alertas) = 0` | só linhas limpas: tira a linha `N/D` de cada mês |

O ranking de `polos_economicos` (`posicao_interior`, por `indice_atracao`) começou com um corte por valor, um palpite.
O top 15 saiu com cidades minúsculas puxadas por uma empresa grande e com **Osasco**, cujo Pix recebido é o de um grande
banco sediado lá. Daí vieram duas regras:

| Regra | Corte | Fica fora do ranking como |
|---|---|---|
| porte | menos de **50 mil** pessoas físicas pagando por mês | `porte pequeno` |
| concentração | valor recebido por empresa acima de **3×** a mediana das cidades candidatas | `concentrado` |

Capitais ficam fora como `capital`. Quem sai do ranking continua na tabela, com o motivo em `situacao_ranking`.

`crescimento_12m_pct` compara com o mesmo mês do ano anterior casando a data por `add_months(mes, -12)`, e não por
`lag(…, 12)`, que conta linhas e desalinharia se faltasse um mês.

**Gold é `CREATE OR REPLACE`.** É pequena e derivada: recalcular inteira é barato, e o Delta guarda as versões.

## 5 · Conferências

| Conferência | Onde |
|---|---|
| landing × API: sem paginação, mês certo, município sem repetição, mês não vazio | `bronze_ingestao.py`, seção 3 (antes de gravar o arquivo) |
| Bronze × landing: um arquivo = uma linha, mês da pasta = mês do conteúdo | `bronze_ingestao.py`, seção 6 |
| Silver × Bronze: chaves distintas na Bronze = linhas na Silver | `03_silver.py`, seção 6 |
| idempotência: o 2º `MERGE` afeta 0 linhas (a célula falha se não afetar) | `03_silver.py`, seção 5 |
| escopo: linhas do mês corrente, da linha `N/D`, marcadas e limpas | `03_silver.py`, seção 6 |
| Gold × Silver: a soma de cada Gold bate com a Silver filtrada, e o grão não repete chave | `04_gold.py`, seção 3 |

## 6 · Como rodar

### Pré-requisitos

- Databricks CLI **0.218 ou mais nova** (`databricks -v`);
- um perfil criado com `databricks auth login --host <URL> --profile <perfil>`;
- o perfil conferido com `databricks auth profiles` (tem que aparecer como válido).

O `databricks.yml` não tem `host`: ele vem do perfil (`--profile`) ou da variável `DATABRICKS_HOST`.

### Primeira carga (manual)

Abra `notebooks/bronze_ingestao.py` no workspace e rode com `inicio=202011` (o default do widget): é o histórico inteiro,
desde o lançamento do Pix. Depois rode `03_silver.py` e `04_gold.py`.

Também dá para fazer a primeira carga pelo Job, depois do deploy (abaixo):

```bash
databricks bundle run pipeline_pix -t dev --profile <perfil> --params inicio=202011
```

### Deploy e execução pelo bundle

```bash
databricks bundle validate -t dev --profile <perfil>
databricks bundle deploy   -t dev --profile <perfil>
databricks bundle summary  -t dev --profile <perfil>                          # link do Job publicado
databricks bundle run pipeline_pix -t dev --profile <perfil>                  # carga normal
databricks bundle run pipeline_pix -t dev --profile <perfil> --params extrair=nao   # só a landing: prova de idempotência
```

Por padrão o Job manda `inicio` e `fim` vazios, e o notebook entende isso como **o mês anterior e o mês corrente**: os
únicos que ainda mudam. Para reprocessar outro intervalo: `--params inicio=202401,fim=202412`.

| Parâmetro | Nível | Default | Uso |
|---|---|---|---|
| `inicio` | Job | `""` | primeiro mês `AAAAMM`. Vazio = mês anterior |
| `fim` | Job | `""` | último mês `AAAAMM`. Vazio = mês corrente |
| `extrair` | Job | `sim` | `sim` chama a API; `nao` usa só a landing |
| `prova_idempotencia` | task `silver` | `sim` | roda o 2º `MERGE` e exige 0 linhas afetadas |

## Limitações conhecidas

- **Uma versão por dia.** O nome do arquivo usa a data da extração. Duas extrações no mesmo dia sobrescrevem o arquivo,
  e o Auto Loader não relê um arquivo que já viu: a versão do dia é a da primeira carga.
- **Revisão ainda sem registro no Change Data Feed.** A Bronze mostra a fonte revisando dados (de 03/12 para 08/12/2026,
  4.870 municípios mudaram em nov/2026, um mês já fechado), e a Silver guarda a versão mais nova. Mas ela foi recriada
  em 08/12 já com essa versão, e o run de 09/12 trouxe os mesmos valores. O primeiro `update_postimage` aparece no
  próximo run com dado novo (detalhes em [docs/ENTREGA.md](docs/ENTREGA.md)).
- **O mês corrente é parcial.** Ele fica na Silver, mas a Gold o ignora.
- **`empresas_recebedoras` é um indicador de alcance, e não um censo.** Uma empresa com operação em dois municípios
  conta duas vezes.
- **Porte da cidade.** A API não traz população: o porte usa a média de pessoas físicas pagadoras por mês.
- **Cortes do ranking.** Os valores de 50 mil pessoas e 3× a mediana foram escolhidos olhando o dado. Não foram
  validados contra uma fonte externa.
- **`sem_movimento`.** A regra existe, mas teve 0 violações até agora.

## 7 · Estrutura do repositório

```
.
├── databricks.yml                 # o bundle (sem host)
├── resources/
│   └── pipeline_pix.job.yml       # Job pipeline_pix: bronze → silver → gold
├── notebooks/
│   ├── bronze_ingestao.py         # API → landing → pix.bronze.municipio_raw
│   ├── 03_silver.py               # → pix.silver.transacoes_municipio (+ qualidade_execucoes)
│   └── 04_gold.py                 # → pix.gold.adocao_pj_por_uf e pix.gold.polos_economicos
├── docs/
│   ├── index.html                 # página do GitHub Pages: gráficos, conferências e prints
│   ├── ENTREGA.md                 # rascunho da issue de entrega
│   ├── job_run.png                # print do run do Job, com as 3 tasks verdes
│   └── silver_idempotencia.png    # print do DESCRIBE HISTORY da Silver: MERGE com 0 inseridas e 0 atualizadas
└── README.md
```

## 8 · Resultados

Contagens de 08/12/2026, nas tabelas recriadas depois da correção do `extraido_em` (roteiro em
[docs/ENTREGA.md](docs/ENTREGA.md)):

| Camada | Tabela | Linhas |
|---|---|---|
| Landing | arquivos em `/Volumes/pix/bronze/landing/pix/municipio` | 150 arquivos, 74 meses (nov/2020 a dez/2026) |
| Bronze | `pix.bronze.municipio_raw` | 150 linhas (uma por arquivo), 835.470 registros de município |
| Silver | `pix.silver.transacoes_municipio` | 412.163 linhas, 74 meses |
| Gold | `pix.gold.adocao_pj_por_uf` | 1.971 linhas (27 UFs × 73 meses fechados) |
| Gold | `pix.gold.polos_economicos` | 5.571 municípios: 398 ranqueados, 13 concentrados, 27 capitais, 5.133 de porte pequeno |

A Bronze tem 423.307 registros a mais que a Silver: são os meses extraídos em mais de um dia (03/12, 06/12 e 08/12). A Silver fica com
uma versão de cada.

| Conferência | Resultado |
|---|---|
| landing × Bronze | 150 = 150 |
| Silver × Bronze | 412.163 chaves na Bronze = 412.163 linhas na Silver |
| Silver sem `extraido_em` | 0 linhas (tem que ser 0) |
| Gold × Silver, `adocao_pj_por_uf` | R$ 65.403.544.113.567,50 nas duas |
| Gold × Silver, `polos_economicos` | R$ 36.362.279.287.028,47 nas duas |
| grão da Gold | linhas = chaves nas duas |
| `crescimento_12m_pct` por `add_months` × por `lag` | 0 diferenças em 1.971 linhas |

Run do Job com todas as tasks verdes:

![Run do Job pipeline_pix](docs/job_run.png)

`DESCRIBE HISTORY` da Silver: o `MERGE` do run com `extrair=nao` (versão 3), com 0 linhas inseridas e 0 atualizadas:

![Idempotência da Silver](docs/silver_idempotencia.png)
