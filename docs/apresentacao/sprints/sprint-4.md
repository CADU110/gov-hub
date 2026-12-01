# Sprint 4 — sub-recursos restantes e dado pessoal

**Objetivo:** fechar os sub-recursos que faltavam. Vários deles (responsáveis,
prepostos, terceirizados, ocorrências) carregam **dado pessoal**, e quatro
vieram vazios em toda amostra da API.

## Issues planejadas

| Trio | Issue | Executada? | PR | Situação |
|---|---|---|---|---|
| 1 | [#32](https://github.com/GovHub-br/gov-hub/issues/32) `contrato_ocorrencia` | sim | [#78](https://github.com/GovHub-br/gov-hub/pull/78) | em revisão |
| 1 | [#33](https://github.com/GovHub-br/gov-hub/issues/33) `contrato_domicilio_bancario` | sim | [#79](https://github.com/GovHub-br/gov-hub/pull/79) | em revisão |
| 2 | [#28](https://github.com/GovHub-br/gov-hub/issues/28) `contrato_responsavel` | sim | [#83](https://github.com/GovHub-br/gov-hub/pull/83) | em revisão |
| 2 | [#29](https://github.com/GovHub-br/gov-hub/issues/29) `contrato_preposto` | sim | [#80](https://github.com/GovHub-br/gov-hub/pull/80) | em revisão |
| 3 | [#27](https://github.com/GovHub-br/gov-hub/issues/27) `contrato_arquivo` | parcial | — | em branch; medição contra a API bloqueada |
| 3 | [#30](https://github.com/GovHub-br/gov-hub/issues/30) `contrato_terceirizado` | parcial | [#84](https://github.com/GovHub-br/gov-hub/pull/84) | em revisão; DAG entregue desligada |
| 4 | [#31](https://github.com/GovHub-br/gov-hub/issues/31) `contrato_despesa_acessoria` | sim | [#82](https://github.com/GovHub-br/gov-hub/pull/82) | em revisão |

**Planejadas: 7 · Executadas: 5 completas e 2 parciais · PRs submetidos: 6 ·
PRs aceitos: 0**.

## O que cada trio entregou

### Trio 1 — [#32](https://github.com/GovHub-br/gov-hub/issues/32) `contrato_ocorrencia` e [#33](https://github.com/GovHub-br/gov-hub/issues/33) `contrato_domicilio_bancario`

- Ocorrências em 16/11 e domicílio bancário em 17/11, com testes e as
  limitações documentadas. PRs [#78](https://github.com/GovHub-br/gov-hub/pull/78)
  (17/11) e [#79](https://github.com/GovHub-br/gov-hub/pull/79) (18/11).
- Reclassificou `contrato_ocorrencia` como dado pessoal no catálogo e
  corrigiu a chave e a classificação do domicílio bancário.
- O mesmo trio revisou os PRs dos outros trios em 24 e 26/11, apontando os
  conflitos com a `main` e como resolvê-los (ver
  [Organização](../organizacao.md)).

### Trio 2 — [#28](https://github.com/GovHub-br/gov-hub/issues/28) `contrato_responsavel` e [#29](https://github.com/GovHub-br/gov-hub/issues/29) `contrato_preposto`

- Prepostos em 23/11, PR [#80](https://github.com/GovHub-br/gov-hub/pull/80)
  em 24/11.
- Responsáveis em 26/11, com a validação na API e a medição no warehouse
  registradas em 30/11; PR [#83](https://github.com/GovHub-br/gov-hub/pull/83)
  em 30/11.

### Trio 3 — [#27](https://github.com/GovHub-br/gov-hub/issues/27) `contrato_arquivo` e [#30](https://github.com/GovHub-br/gov-hub/issues/30) `contrato_terceirizado`

- **Arquivos:** testes em 16 e 23/11, DAG em 23/11, validação automatizada
  contra a API e reexecução no warehouse em 25/11. A estrutura do payload foi
  lida do código-fonte público do Comprasnet Contratos, que revelou um campo
  (`origem`) que vem sempre `"SEI"` por bug na fonte.
- **Terceirizados:** teste, DAG e documentação em 25 e 26/11. A API devolveu
  lista vazia em toda amostra e, a partir de 25/11, passou a recusar conexão.
  A DAG foi entregue **fora do `dag_selector`**, como a própria issue previa
  para esse caso: ligá-la significaria milhares de chamadas semanais gravando
  dado pessoal que ninguém conferiu contra a fonte. PR [#84](https://github.com/GovHub-br/gov-hub/pull/84) em 01/12.
- **Por que "parcial":** a medição contra a API, critério das duas issues,
  não pôde ser feita com a API fora do ar para a rede de desenvolvimento.
  Arquivos ainda está sem PR porque a branch sai da de cronograma ([#24](https://github.com/GovHub-br/gov-hub/issues/24)), que por sua vez
  espera o [#55](https://github.com/GovHub-br/gov-hub/pull/55). A ordem de entrada ficou registrada nas notas da branch.

### Trio 4 — [#31](https://github.com/GovHub-br/gov-hub/issues/31) `contrato_despesa_acessoria`

- DAG e descrição no catálogo em 25/11, a partir do código-fonte da API (a
  entidade veio vazia nas amostras). PR
  [#82](https://github.com/GovHub-br/gov-hub/pull/82) em 25/11.
