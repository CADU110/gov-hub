# Sprint 1 — fundação e enumerações

**Objetivo:** preparar o sistema `contratos_gov` no framework e ingerir as
listas de que todas as outras DAGs dependem: órgãos, unidades gestoras e
cabeçalhos de contratos ativos.

## Issues planejadas

| Grupo | Issue | Combinado | Implementada? | PR | Situação |
|---|---|---|---|---|---|
| 1 | [#15](https://github.com/GovHub-br/gov-hub/issues/15) fundação | preparação; precisa ocorrer antes das outras, até o dia 20 | sim | [#38](https://github.com/GovHub-br/gov-hub/pull/38) | **aceito** em 28/09 |
| 2 | [#16](https://github.com/GovHub-br/gov-hub/issues/16) `unidade_contratante` | entregar até o dia 24 | sim | [#40](https://github.com/GovHub-br/gov-hub/pull/40) | em revisão |
| 3 | [#18](https://github.com/GovHub-br/gov-hub/issues/18) `contrato_ativo` | começa quando o grupo 2 terminar | sim | [#40](https://github.com/GovHub-br/gov-hub/pull/40) (integrado no [fork #1](https://github.com/CADU110/gov-hub/pull/1)) | em revisão |
| 4 | [#17](https://github.com/GovHub-br/gov-hub/issues/17) `orgao_contratante` | em paralelo | sim | [#39](https://github.com/GovHub-br/gov-hub/pull/39) | **aceito** em 28/09; issue fechada |

**Planejadas: 4 · Implementadas: 4 · PRs submetidos: 3 · PRs aceitos: 2**.

## O que cada grupo entregou

### Grupo 1 — [#15](https://github.com/GovHub-br/gov-hub/issues/15) fundação

- PR [#38](https://github.com/GovHub-br/gov-hub/pull/38), aberto em 21/09 e
  aceito em 28/09 (+1.365 linhas, 16 arquivos).
- Catalogou o sistema em `catalogo/sistemas/contratos_gov.yml` e criou a base
  da ingestão (cliente HTTP da API).
- Fez o **teste de carga** contra a API de produção (30 UGs, concorrência 1,
  2 e 4, zero erro) e fixou as decisões operacionais que as outras issues
  consomem: concorrência 4, horários fora da janela do Compras.gov.br,
  escopo de detalhamento por órgão. Ver as
  [notas da ingestão](https://github.com/GovHub-br/gov-hub/blob/main/docs/notas/contratos-gov-ingestao.md).

### Grupo 2 — [#16](https://github.com/GovHub-br/gov-hub/issues/16) `unidade_contratante`

- Primeiro commit em 23/09 (carga completa de unidades), ajuste de domínio e
  agendamento em 24/09, dentro do prazo combinado.
- PR [#40](https://github.com/GovHub-br/gov-hub/pull/40) aberto em 01/10.
  Ele é a base da cadeia: o [#49](https://github.com/GovHub-br/gov-hub/pull/49) e os sub-recursos dependem da raw de
  `unidade_contratante`, por isso a ordem de merge combinada começa por ele.

### Grupo 3 — [#18](https://github.com/GovHub-br/gov-hub/issues/18) `contrato_ativo`

- Começou depois do grupo 2, como combinado: o teste que fixa o contrato da
  DAG entrou em 24/09, a DAG em 25/09 e o alerta de "UG que tinha contrato e
  voltou vazia" em 29/09.
- Como depende da raw de `unidade_contratante`, foi integrado na branch do
  grupo 2 pelo PR interno [fork #1](https://github.com/CADU110/gov-hub/pull/1)
  (aceito em 01/10) e chega ao upstream dentro do [#40](https://github.com/GovHub-br/gov-hub/pull/40).

### Grupo 4 — [#17](https://github.com/GovHub-br/gov-hub/issues/17) `orgao_contratante`

- PR [#39](https://github.com/GovHub-br/gov-hub/pull/39), aberto em 23/09 e
  aceito em 28/09. Primeira issue da equipe fechada no GitHub.
- Criou a DAG diária de órgãos e os testes. Antes de gravar, a DAG recusa
  resposta vazia, código fora do formato de cinco dígitos e código duplicado.
- Em 23/09, a API devolveu 600 órgãos. Duas execuções no warehouse mantiveram
  600 linhas, com os mesmos códigos da API e os zeros à esquerda preservados.

## Fora das issues

- [#35](https://github.com/GovHub-br/gov-hub/pull/35) (henriquecarv3): troca
  as imagens do MinIO do compose local para quay.io e propaga o `--env-file`.
  Aberto e aceito em 16/09, antes de a ingestão começar.
