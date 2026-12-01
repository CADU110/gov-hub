# Metodologia dos números

Os números descrevem o estado das branches, issues e pull requests conferido
em **01/12/2026**, no horário de Brasília. O levantamento cobre as entregas
técnicas da equipe para o Contratos.gov.br e as correções do framework
associadas a elas.

## Issues

A equipe distribuiu entre os quatro grupos as 19 issues de
[#15](https://github.com/GovHub-br/gov-hub/issues/15) a
[#33](https://github.com/GovHub-br/gov-hub/issues/33). A tabela individual
repete para cada pessoa a quantidade de issues atribuídas ao grupo.

A [visão geral das sprints](sprints/index.md) indica a implementação em branch
e registra as pendências de validação de cada entrega. A situação do PR e o
estado da issue vêm de registros distintos no GitHub. Por exemplo, o PR de
fundação teve merge e a issue do épico continuava aberta.
[Issue #15](https://github.com/GovHub-br/gov-hub/issues/15) ·
[PR #38](https://github.com/GovHub-br/gov-hub/pull/38).

## Pull requests

Contamos 20 PRs submetidos ao repositório da organização por integrantes da
equipe e dois PRs de entrega abertos no fork. Os dois últimos correspondem a
publicações e garantias. O PR interno que reuniu as branches de contratos
ativos e de unidades gestoras ficou fora do indicador de submissões, pois
essa integração foi apresentada no PR #40 da organização.
[PRs da organização](https://github.com/GovHub-br/gov-hub/pulls) ·
[Integração no fork](https://github.com/CADU110/gov-hub/pull/1) ·
[PR #40](https://github.com/GovHub-br/gov-hub/pull/40).

Cada PR conta uma vez, em nome de quem o abriu. “Aceito” significa que houve
merge. Para os abertos, o gráfico destaca a aprovação e o pedido de alterações
conforme a situação da revisão no GitHub. A tabela também inclui as quatro
correções do framework fora das 19 issues.
[PR #35](https://github.com/GovHub-br/gov-hub/pull/35) ·
[PR #50](https://github.com/GovHub-br/gov-hub/pull/50) ·
[PR #51](https://github.com/GovHub-br/gov-hub/pull/51) ·
[PR #61](https://github.com/GovHub-br/gov-hub/pull/61).

## Commits

1. Reunimos os commits das branches técnicas `feat/*` e `fix/*` do fork que
   estavam fora da `main` do fork. A branch `feat/docs` e a publicação
   `gh-pages` pertencem ao site da apresentação e ficam fora desse recorte.
2. Acrescentamos os commits originais dos 20 PRs da organização e dos três PRs
   internos do fork. Assim entram também as entregas já integradas. Um
   *squash* da `main` representa a integração de um PR cujos commits originais
   já foram considerados.
3. Selecionamos os commits de autoria dos integrantes, unificando nomes e
   logins. Descartamos merges com dois ou mais pais. Nas branches empilhadas
   ou rebaseadas, contamos uma vez cada combinação de login do autor, instante
   de autoria em UTC e assunto do commit.
4. Lemos os registros `Co-authored-by` da mensagem de cada commit. Cada
   colega identificado recebe uma participação como coautor. Um registro de
   ferramenta fica fora da contagem de pessoas.

As colunas “Sem coautor da equipe” e “Com coautor da equipe” dividem os
commits de cada autor. A coluna “Participações” soma autoria e coautoria.
Na tabela de duplas, cada vínculo direto entre autor e coautor vale um.
[Commits e pares por membro](equipe.md#commits-por-membro).

## Limitações

O histórico registra a coautoria declarada. Há também colaboração em commits
separados, revisões e decisões em grupo. Na entrega de contratos ativos,
por exemplo, os três integrantes do grupo 3 assinaram commits distintos de
teste, implementação e validação. [Commits do PR de integração](https://github.com/CADU110/gov-hub/pull/1/commits).
