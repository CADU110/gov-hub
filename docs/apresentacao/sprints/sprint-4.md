# Sprint 4 — sub-recursos restantes e dado pessoal

**Objetivo:** fechar os sub-recursos que faltavam. Vários deles (responsáveis,
prepostos, terceirizados, ocorrências) carregam **dado pessoal**, e quatro
sub-recursos ficaram sem dados observados nas amostras iniciais da API.

## Issues planejadas

| Grupo | Issue | Implementada? | PR | Situação |
|---|---|---|---|---|
| 1 | [#32](https://github.com/GovHub-br/gov-hub/issues/32) `contrato_ocorrencia` | sim | [#78](https://github.com/GovHub-br/gov-hub/pull/78) | em revisão |
| 1 | [#33](https://github.com/GovHub-br/gov-hub/issues/33) `contrato_domicilio_bancario` | sim | [#79](https://github.com/GovHub-br/gov-hub/pull/79) | em revisão |
| 2 | [#28](https://github.com/GovHub-br/gov-hub/issues/28) `contrato_responsavel` | sim | [#83](https://github.com/GovHub-br/gov-hub/pull/83) | em revisão |
| 2 | [#29](https://github.com/GovHub-br/gov-hub/issues/29) `contrato_preposto` | sim | [#80](https://github.com/GovHub-br/gov-hub/pull/80) | em revisão |
| 3 | [#27](https://github.com/GovHub-br/gov-hub/issues/27) `contrato_arquivo` | sim | [#85](https://github.com/GovHub-br/gov-hub/pull/85) | em revisão, API medida, 1 teste de integração falhou |
| 3 | [#30](https://github.com/GovHub-br/gov-hub/issues/30) `contrato_terceirizado` | sim | [#84](https://github.com/GovHub-br/gov-hub/pull/84) | em revisão, DAG habilitada no PR |
| 4 | [#31](https://github.com/GovHub-br/gov-hub/issues/31) `contrato_despesa_acessoria` | sim | [#82](https://github.com/GovHub-br/gov-hub/pull/82) | em revisão |

**Planejadas: 7 · Implementadas: 7 · PRs submetidos: 7 ·
PRs aceitos: 0**.

## O que cada grupo entregou

### Grupo 1 — [#32](https://github.com/GovHub-br/gov-hub/issues/32) `contrato_ocorrencia` e [#33](https://github.com/GovHub-br/gov-hub/issues/33) `contrato_domicilio_bancario`

- Ocorrências em 16/11 e domicílio bancário em 17/11, com testes e as
  limitações documentadas. PRs [#78](https://github.com/GovHub-br/gov-hub/pull/78)
  (17/11) e [#79](https://github.com/GovHub-br/gov-hub/pull/79) (18/11).
- Reclassificou `contrato_ocorrencia` como dado pessoal no catálogo e
  corrigiu a chave e a classificação do domicílio bancário. Em 01/12,
  um dos 40 contratos consultados retornou dados bancários e confirmou a
  estrutura esperada. [Medição da issue #33](https://github.com/CADU110/gov-hub/commit/8427361e16cc9b9a13d8a494ff250817de1915b3)
- O mesmo grupo revisou os PRs dos outros grupos em 24 e 26/11, apontando os
  conflitos com a `main` e como resolvê-los (ver
  [Organização](../organizacao.md)).

### Grupo 2 — [#28](https://github.com/GovHub-br/gov-hub/issues/28) `contrato_responsavel` e [#29](https://github.com/GovHub-br/gov-hub/issues/29) `contrato_preposto`

- Prepostos em 23/11, PR [#80](https://github.com/GovHub-br/gov-hub/pull/80)
  em 24/11.
- Responsáveis em 26/11, com a validação na API e a medição no warehouse
  registradas em 30/11; PR [#83](https://github.com/GovHub-br/gov-hub/pull/83)
  em 30/11.

### Grupo 3 — [#27](https://github.com/GovHub-br/gov-hub/issues/27) `contrato_arquivo` e [#30](https://github.com/GovHub-br/gov-hub/issues/30) `contrato_terceirizado`

- **Arquivos.** Em 01/12, o grupo confirmou os nove campos da API e a unicidade
  de `id` em duas amostras. A reexecução preservou a contagem no warehouse.
  Dos seis testes de integração, cinco passaram. Um falhou porque o cliente
  Postgres gravou um valor nulo de `link_sei` como o texto `'NaN'`. A correção
  está no [PR #51](https://github.com/GovHub-br/gov-hub/pull/51). PR
  [#85](https://github.com/GovHub-br/gov-hub/pull/85) em 01/12; o
  [#84](https://github.com/GovHub-br/gov-hub/pull/84), empilhado sobre ele,
  aponta o #85 para a revisão da #27. [Medição e resultados dos testes](https://github.com/CADU110/gov-hub/blob/944cba1878f9eb6035d1fe27b9ae656ea9af522a/docs/notas/contratos-gov-ingestao.md)
- **Terceirizados.** Em 01/12, o grupo consultou 173 contratos da UG 110161.
  Encontrou 1.430 registros em 57 contratos, todos com `id` distinto. A
  medição confirmou os 19 campos e o grupo habilitou a DAG no PR. O PR
  permanece aberto e registra que a suíte completa não foi executada
  localmente. [PR #84](https://github.com/GovHub-br/gov-hub/pull/84)

### Grupo 4 — [#31](https://github.com/GovHub-br/gov-hub/issues/31) `contrato_despesa_acessoria`

- DAG e descrição no catálogo em 25/11, a partir do código-fonte da API (a
  entidade veio vazia nas amostras). PR
  [#82](https://github.com/GovHub-br/gov-hub/pull/82) em 25/11.
