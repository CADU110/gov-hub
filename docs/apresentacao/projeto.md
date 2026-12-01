# O projeto

## Gov Hub BR

O Gov Hub BR é um data-framework compartilhado por projetos de dados públicos
do governo federal. Ele junta, num monorepo, o código do framework (plugins,
helpers, macros dbt, catálogo de chaves) e o código dos órgãos consumidores
(DAGs e projetos dbt por órgão).

| Camada | Ferramenta |
|---|---|
| Orquestração | Apache Airflow 3.2 (TaskFlow) |
| Transformação | dbt 1.12 + Astronomer Cosmos |
| Warehouse local | PostgreSQL |
| Object storage local | MinIO |
| Consumo | Apache Superset |

As decisões de arquitetura estão registradas nos [ADRs](https://github.com/GovHub-br/gov-hub/blob/main/docs/adr/README.md).
As que mais pesaram no nosso trabalho:

- **ADR-0011 e ADR-0021**: nenhuma DAG de ingestão importa cliente de banco.
  Toda DAG grava com `landing_zone.write_raw(...)`, e o backend
  (`object_storage` ou `warehouse`) é escolhido por configuração.
- **ADR-0006**: arquitetura medallion (raw → Bronze → Silver → Gold).
- **ADR-0017**: cruzamento entre sistemas só por chaves conformadas
  catalogadas em `catalogo/chaves.yml`.
- **ADR-0005**: o `dag_selector` decide quais DAGs cada deployment carrega.

## O que a equipe construiu: o sistema `contratos_gov`

Antes do nosso trabalho, o Gov Hub ingeria um único sistema estruturante, o
**Compras.gov.br** (23 DAGs). O **Contratos.gov.br** é o sistema de gestão
dos contratos que nascem dessas compras: vigência, aditivos, empenhos,
faturas, fiscais e prepostos.

A API pública do Contratos.gov.br tem 20 endpoints abertos. A issue [#15](https://github.com/GovHub-br/gov-hub/issues/15) os
dividiu em 18 entidades, cada uma com a sua issue e a sua DAG:

```mermaid
flowchart LR
    F["#15 fundação<br/>catálogo, cliente HTTP,<br/>decisões operacionais"]
    F --> U["#16 unidade_contratante"]
    F --> O["#17 orgao_contratante"]
    U --> A["#18 contrato_ativo"]
    U --> I["#19 contrato_inativo"]
    A --> S["sub-recursos por contrato<br/>#20 a #33"]
    I --> S
    S --> R[("zona raw<br/>contratos_gov.*")]
    R --> B["Bronze / Silver (dbt)"]
    click F "https://github.com/GovHub-br/gov-hub/issues/15" _blank
    click U "https://github.com/GovHub-br/gov-hub/issues/16" _blank
    click O "https://github.com/GovHub-br/gov-hub/issues/17" _blank
    click A "https://github.com/GovHub-br/gov-hub/issues/18" _blank
    click I "https://github.com/GovHub-br/gov-hub/issues/19" _blank
    click S "https://github.com/GovHub-br/gov-hub/issues?q=is%3Aissue+contrato_" _blank
```

| Fase | Entidades | Como a DAG lê a API |
|---|---|---|
| 1 — enumeração | `unidade_contratante`, `orgao_contratante` | uma chamada, carga completa, diária |
| 2 — cabeçalhos | `contrato_ativo`, `contrato_inativo` | uma chamada por unidade gestora (UG), semanal |
| 3 e 4 — sub-recursos | histórico, item, empenho, fatura, cronograma, publicação, garantia, arquivo, responsável, preposto, terceirizado, despesa acessória, ocorrência, domicílio bancário | uma chamada por contrato, dentro de um escopo de órgãos configurável |

Cada DAG segue o mesmo molde:

1. Lê da raw a lista de que precisa (UGs ou contratos), sem tocar em banco
   diretamente.
2. Divide a lista em blocos (`batching.chunked`) para não estourar o
   `max_map_length` do Airflow.
3. Chama a API com concorrência limitada (`max_active_tis_per_dag=4`,
   decidida por teste de carga).
4. Valida o lote antes de gravar: `contrato_id` do payload igual ao da URL,
   `id` único, contrato vazio tratado como caso normal.
5. Grava com `write_raw(..., primary_key=[...])`, que vira upsert no backend
   `warehouse`.
6. Entra no catálogo (`catalogo/sistemas/contratos_gov.yml`) com chave
   primária e classificação de dado pessoal, e o `sources.yml` do dbt é
   regenerado a partir dele.

As medições e decisões operacionais de cada entidade (concorrência, horários,
escopo, chaves primárias, particularidades do payload) estão nas
[notas da ingestão](https://github.com/GovHub-br/gov-hub/blob/main/docs/notas/contratos-gov-ingestao.md).
