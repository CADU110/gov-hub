# Organização da equipe

As decisões abaixo foram tomadas ao longo das quatro sprints. Para cada uma,
o que decidimos, por quê e onde isso aparece no repositório.

## 1. Quatro trios, uma entidade da API por trio

**Decisão:** dividir a equipe em quatro trios e dar a cada trio uma issue por
sprint (duas na sprint 4, quando sobraram mais entidades que trios).

**Por quê:** o épico ([#15](https://github.com/GovHub-br/gov-hub/issues/15)) já vinha quebrado em uma issue por entidade da
API, e cada entidade é uma DAG independente, com teste, catálogo e medição
próprios. Uma entidade por trio dá a cada grupo uma entrega completa, de
ponta a ponta, sem dois grupos editando a mesma DAG.

## 2. Uma issue de fundação antes de todas as outras

**Decisão:** na sprint 1, o trio 1 ficou com a [#15](https://github.com/GovHub-br/gov-hub/issues/15) (fundação) com prazo até o
dia 20, antes das demais.

**Por quê:** todas as DAGs precisam das mesmas respostas: com que
concorrência chamar a API, em que horário rodar, quantos contratos
detalhar. O trio 1 fez o teste de carga e registrou essas decisões nas
[notas da ingestão](https://github.com/GovHub-br/gov-hub/blob/main/docs/notas/contratos-gov-ingestao.md), e as outras issues
as consomem como dado de entrada, em vez de cada trio decidir de novo.

## 3. Sequenciar os trios pela dependência entre as DAGs

**Decisão:** na sprint 1, o trio 3 ([#18](https://github.com/GovHub-br/gov-hub/issues/18), contratos ativos) só começou quando o
trio 2 terminou a [#16](https://github.com/GovHub-br/gov-hub/issues/16) (unidades gestoras), com entrega combinada para o dia
24. O trabalho do trio 3 foi integrado na branch do trio 2 por um PR interno
do fork ([fork #1](https://github.com/CADU110/gov-hub/pull/1)).

**Por quê:** a DAG de contratos varre UG por UG, e a lista de UGs sai da raw
de `unidade_contratante`. Sem ela, a [#18](https://github.com/GovHub-br/gov-hub/issues/18) não tem como rodar nem ser testada.

## 4. Trabalhar no fork, abrir PR no upstream

**Decisão:** o trabalho acontece no fork
[CADU110/gov-hub](https://github.com/CADU110/gov-hub), e cada issue vira um
PR contra [GovHub-br/gov-hub](https://github.com/GovHub-br/gov-hub).

**Por quê:** o repositório da organização é compartilhado com outros times e
tem revisão por domínio (CODEOWNERS e labels `team:*`). O fork dá à equipe um
lugar para integrar o trabalho entre trios, como no [fork #1](https://github.com/CADU110/gov-hub/pull/1), sem depender da
revisão do upstream a cada passo.

## 5. Pareamento registrado nos commits

**Decisão:** quando o trabalho é feito em par ou em trio, o commit leva
`Co-authored-by` dos colegas.

**Por quê:** é o que deixa visível, no histórico, quem participou de cada
mudança. 42 dos 72 commits da equipe (58%) estão em par; o detalhe por
membro está em [Equipe e métricas](equipe.md).

## 6. Branches empilhadas e ordem de merge combinada

**Decisão:** as branches dos sub-recursos saem uma da outra, não da `main`, e
os PRs entram numa ordem combinada:
[#40](https://github.com/GovHub-br/gov-hub/pull/40) → [#49](https://github.com/GovHub-br/gov-hub/pull/49) → [#62](https://github.com/GovHub-br/gov-hub/pull/62) → [#51](https://github.com/GovHub-br/gov-hub/pull/51) → [#60](https://github.com/GovHub-br/gov-hub/pull/60), e em paralelo [#52](https://github.com/GovHub-br/gov-hub/pull/52) → [#57](https://github.com/GovHub-br/gov-hub/pull/57). Para os
sub-recursos do trio 3: inativo ([#19](https://github.com/GovHub-br/gov-hub/issues/19)), empenho ([#22](https://github.com/GovHub-br/gov-hub/issues/22)), item ([#21](https://github.com/GovHub-br/gov-hub/issues/21)), cronograma
([#24](https://github.com/GovHub-br/gov-hub/issues/24)), arquivos ([#27](https://github.com/GovHub-br/gov-hub/issues/27)).

**Por quê:** os sub-recursos reutilizam o que a DAG anterior criou (o helper
de escopo nasceu com empenhos, a validação de `contrato_id` com itens).
Esperar cada merge para começar a issue seguinte teria parado a equipe. O
custo é que um PR aberto cedo mostra o diff das issues de baixo; por isso o
trio 3 segurou os PRs de cronograma e arquivos até o anterior entrar (o de
terceirizados foi aberto em 01/12, no [#84](https://github.com/GovHub-br/gov-hub/pull/84)). A ordem foi combinada com o revisor no
[#49](https://github.com/GovHub-br/gov-hub/pull/49) e registrada nas notas da
branch de arquivos.

## 7. Revisão cruzada entre trios

**Decisão:** membros de um trio revisam os PRs dos outros antes da revisão do
upstream, conferindo conflitos com a `main` e propondo a resolução.

**Exemplo:** em 24/11, MateuSansete (trio 1) verificou os PRs [#52](https://github.com/GovHub-br/gov-hub/pull/52), [#55](https://github.com/GovHub-br/gov-hub/pull/55) e [#57](https://github.com/GovHub-br/gov-hub/pull/57)
contra a `main` atual, listou cada conflito e a forma de resolver; os autores
resolveram, e a conferência foi refeita em 26/11. leozinlima (trio 1)
simulou os merges e publicou a ordem sem conflito no [#49](https://github.com/GovHub-br/gov-hub/pull/49) e no [#52](https://github.com/GovHub-br/gov-hub/pull/52).

## 8. Correções do framework em PR próprio

**Decisão:** quando a ingestão esbarra num defeito do framework, a correção
vai num PR separado, não dentro do PR da issue
([#35](https://github.com/GovHub-br/gov-hub/pull/35),
[#50](https://github.com/GovHub-br/gov-hub/pull/50),
[#51](https://github.com/GovHub-br/gov-hub/pull/51),
[#61](https://github.com/GovHub-br/gov-hub/pull/61)).

**Por quê:** `airflow/plugins/` e o compose têm outro dono no CODEOWNERS e
merecem revisão própria; e trazer os mesmos commits para dentro do PR da
issue os duplicaria em dois PRs.

## 9. Decisão operacional em nota, decisão de arquitetura em ADR

**Decisão:** o que é "como operar" a ingestão (concorrência, horários,
escopo, chave de cada entidade, particularidades do payload) fica em
[`docs/notas/contratos-gov-ingestao.md`](https://github.com/GovHub-br/gov-hub/blob/main/docs/notas/contratos-gov-ingestao.md),
com a medição que sustenta cada escolha. ADR só para arquitetura.

**Por quê:** as decisões operacionais mudam com a medição seguinte; o ADR
aceito não é editado retroativamente. A nota pode ser atualizada a cada
issue, e cada sub-recurso acrescentou a sua seção.

## 10. Medir antes de decidir, e dizer quando não mediu

**Decisão:** cada DAG de sub-recurso vem com uma medição contra a API
(contagem de linhas, `id` distintos, reexecução sem duplicar). Quando não deu
para medir, a decisão é marcada como hipótese.

**Exemplo:** a medição de empenhos mudou a chave primária de `id` para
`(contrato_id, id)`; a de terceirizados ([#84](https://github.com/GovHub-br/gov-hub/pull/84)) não pôde ser feita, e a DAG foi
entregue desligada em vez de ligada às cegas.
