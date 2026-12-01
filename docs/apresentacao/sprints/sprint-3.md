# Sprint 3 — sub-recursos financeiros e de publicidade

**Objetivo:** seguir com os sub-recursos por contrato: faturas, cronograma,
publicações no DOU e garantias.

## Issues planejadas

| Grupo | Issue | Implementada? | PR | Situação |
|---|---|---|---|---|
| 1 | [#25](https://github.com/GovHub-br/gov-hub/issues/25) `contrato_publicacao` | sim | [#60](https://github.com/GovHub-br/gov-hub/pull/60) (e [fork #2](https://github.com/CADU110/gov-hub/pull/2)) | em revisão |
| 2 | [#23](https://github.com/GovHub-br/gov-hub/issues/23) `contrato_fatura` | sim | [#58](https://github.com/GovHub-br/gov-hub/pull/58) | em revisão |
| 3 | [#24](https://github.com/GovHub-br/gov-hub/issues/24) `contrato_cronograma` | sim | — | em branch (`feat/contrato_cronograma`), aguardando o [#55](https://github.com/GovHub-br/gov-hub/pull/55) |
| 4 | [#26](https://github.com/GovHub-br/gov-hub/issues/26) `contrato_garantia` | sim | [#57](https://github.com/GovHub-br/gov-hub/pull/57) (e [fork #3](https://github.com/CADU110/gov-hub/pull/3), fechado) | em revisão |

**Planejadas: 4 · Implementadas: 4 · PRs submetidos: 3 de issue no upstream + 2
no fork · PRs aceitos: 0**.

## O que cada grupo entregou

### Grupo 1 — [#25](https://github.com/GovHub-br/gov-hub/issues/25) `contrato_publicacao`

- DAG em 26/10, com a correção que grava um arquivo por contrato no
  `object_storage` e a documentação da falha de acesso da API.
- Primeiro foi aberto dentro do fork, empilhado sobre o histórico
  ([fork #2](https://github.com/CADU110/gov-hub/pull/2)); depois, no
  upstream, como [#60](https://github.com/GovHub-br/gov-hub/pull/60) (28/10).

### Grupo 2 — [#23](https://github.com/GovHub-br/gov-hub/issues/23) `contrato_fatura`

- DAG em 26/10 e PR [#58](https://github.com/GovHub-br/gov-hub/pull/58) em
  27/10.

### Grupo 3 — [#24](https://github.com/GovHub-br/gov-hub/issues/24) `contrato_cronograma`

- Teste em 22/10, DAG e validação do lote antes da escrita em 26/10.
- Medição em 50 contratos: 566 parcelas, nenhum `id` repetido; 10 dos 50
  contratos não têm cronograma, o que a DAG trata como caso normal.
- **Não tem PR**: a branch sai da de itens ([#21](https://github.com/GovHub-br/gov-hub/issues/21)), e abrir o PR antes do merge
  do [#55](https://github.com/GovHub-br/gov-hub/pull/55) mostraria ao revisor o diff das duas issues juntas.

### Grupo 4 — [#26](https://github.com/GovHub-br/gov-hub/issues/26) `contrato_garantia`

- DAG e testes em 26/10. A primeira tentativa de PR
  ([fork #3](https://github.com/CADU110/gov-hub/pull/3), gabrielfreitass1)
  foi aberta contra a `main` do fork e fechada; o PR que vale é o
  [#57](https://github.com/GovHub-br/gov-hub/pull/57) (ArtyMend07, 27/10).
- A DAG descarta cópias idênticas no mesmo contrato. Se o mesmo `id` vier com
  conteúdo diferente, ela falha antes de gravar.
- Em 50 contratos da UG 201057, gravou 7 garantias com os valores conferidos
  na API. A segunda execução no warehouse não duplicou linhas.
- Nos 178 contratos ativos e inativos da mesma UG, a medição encontrou 14
  garantias, sem `id` repetido.

## Fora das issues

- [#61](https://github.com/GovHub-br/gov-hub/pull/61) (leozinlima, 28/10): a
  imagem do GitHub Actions passou a reconhecer `.parquet`, e um teste de
  e-mail que usava essa extensão como "tipo desconhecido" quebrou o CI de
  **todos** os PRs novos. O PR trocou por uma extensão inventada e foi
  aceito em 17/11.
