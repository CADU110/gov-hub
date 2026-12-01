# Sprint 2 — inativos e primeiros sub-recursos

**Objetivo:** completar os cabeçalhos (contratos inativos) e abrir os
primeiros sub-recursos por contrato, o que exigiu decidir como limitar o
volume de chamadas.

## Issues planejadas

| Grupo | Issue | Implementada? | PR | Situação |
|---|---|---|---|---|
| 1 | [#19](https://github.com/GovHub-br/gov-hub/issues/19) `contrato_inativo` | sim | [#49](https://github.com/GovHub-br/gov-hub/pull/49) | **aprovado**, aguarda o merge do [#40](https://github.com/GovHub-br/gov-hub/pull/40) |
| 2 | [#20](https://github.com/GovHub-br/gov-hub/issues/20) `contrato_historico` | sim | [#62](https://github.com/GovHub-br/gov-hub/pull/62) | em revisão |
| 3 | [#21](https://github.com/GovHub-br/gov-hub/issues/21) `contrato_item` | sim | [#55](https://github.com/GovHub-br/gov-hub/pull/55) | em revisão |
| 4 | [#22](https://github.com/GovHub-br/gov-hub/issues/22) `contrato_empenho` | sim | [#52](https://github.com/GovHub-br/gov-hub/pull/52) | em revisão |

**Planejadas: 4 · Implementadas: 4 · PRs submetidos: 4 · PRs aceitos: 0**
(1 aprovado aguardando merge).

## O que cada grupo entregou

### Grupo 1 — [#19](https://github.com/GovHub-br/gov-hub/issues/19) `contrato_inativo`

- DAG em 07/10, PR [#49](https://github.com/GovHub-br/gov-hub/pull/49) em
  08/10, aprovado na revisão do upstream.
- Mediu que dois terços das UGs não têm contrato inativo. Por isso a DAG só
  trata "nenhum contrato" como anomalia a partir de 50 UGs varridas.
- Descobriu que `/api/contrato/unidades` lista, na prática, só UGs com
  contrato **ativo**: UG só com inativo fica fora da varredura. A lacuna foi
  aceita e registrada.
- Foi na conversa deste PR que a equipe combinou com o revisor a **ordem de
  merge** da cadeia inteira (ver [Organização](../organizacao.md)).

### Grupo 2 — [#20](https://github.com/GovHub-br/gov-hub/issues/20) `contrato_historico`

- DAG em 13/10. O PR [#62](https://github.com/GovHub-br/gov-hub/pull/62) foi
  aberto em 28/10, junto com o ajuste que passou a exigir só a tag de sistema
  nas DAGs da pasta.

### Grupo 3 — [#21](https://github.com/GovHub-br/gov-hub/issues/21) `contrato_item`

- Teste que fixa o contrato da DAG em 09/10, DAG em 12/10 e, no mesmo dia, a
  correção que passou a **conferir** o `contrato_id` do payload em vez de
  sobrescrevê-lo. PR [#55](https://github.com/GovHub-br/gov-hub/pull/55) em
  18/10.
- Medição em 50 contratos: 147 itens, nenhum `id` repetido entre contratos.

### Grupo 4 — [#22](https://github.com/GovHub-br/gov-hub/issues/22) `contrato_empenho`

- DAG e PR [#52](https://github.com/GovHub-br/gov-hub/pull/52) em 08/10.
- Primeiro sub-recurso, por isso criou o helper
  `contratos_gov_scope.py`, que resolve o escopo de órgãos e que as DAGs
  seguintes reutilizam.
- Mediu 80 contratos e encontrou o mesmo `id` de empenho em vários
  contratos. A chave primária passou de `id` para `(contrato_id, id)`; com
  `id` sozinho, o upsert teria reduzido 3.192 vínculos a 1.627 linhas.

## Fora das issues

- [#50](https://github.com/GovHub-br/gov-hub/pull/50) e
  [#51](https://github.com/GovHub-br/gov-hub/pull/51) (leozinlima, 08/10):
  MinIO fora do perfil padrão do compose e preservação de tipos no
  `cliente_postgres`. Ficaram em PRs separados porque mexem em código do
  framework, que tem outro dono no CODEOWNERS.
