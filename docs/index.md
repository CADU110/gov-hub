# GCES: contribuição open source no Gov Hub BR

Este site apresenta o trabalho da nossa equipe na disciplina de **Gerência de
Configuração e Evolução de Software (GCES)**. A proposta da disciplina é
colaborar com um projeto open source real, e o projeto que escolhemos é o
**[Gov Hub BR](https://gov-hub.io)**: um data-framework aberto e compartilhado
para pipelines de dados públicos brasileiros.

Como colaboradores externos, seguimos o fluxo do projeto: issues abertas pelos
mantenedores, fork, pull requests revisados no repositório da organização e as
regras de CI e de contribuição do Gov Hub. Ao longo de quatro sprints, levamos
para o framework um sistema estruturante novo, o **Contratos.gov.br**: cada
entidade da API aberta virou uma DAG do Airflow que grava na zona raw, pronta
para as camadas Bronze e Silver do dbt.

O trabalho acontece no fork
[CADU110/gov-hub](https://github.com/CADU110/gov-hub), e os pull requests
são abertos contra o repositório da organização,
[GovHub-br/gov-hub](https://github.com/GovHub-br/gov-hub). As issues são as
[#15](https://github.com/GovHub-br/gov-hub/issues/15) a [#33](https://github.com/GovHub-br/gov-hub/issues/33) do upstream, acompanhadas no
[quadro do projeto](https://github.com/orgs/GovHub-br/projects/4/views/11).

## Em números

| | Total |
|---|---|
| Sprints | 4 |
| Equipe | 13 integrantes em quatro grupos |
| Issues planejadas para a equipe | 19 ([#15](https://github.com/GovHub-br/gov-hub/issues/15) a [#33](https://github.com/GovHub-br/gov-hub/issues/33)) |
| Issues com trabalho em branch | 19 de 19 (17 com PR submetido ao repositório da organização, 2 aguardando PR próprio) |
| Issues fechadas no GitHub | 1 ([#17](https://github.com/GovHub-br/gov-hub/issues/17)) |
| PRs submetidos | 22 (20 no upstream, 2 internos ao fork) |
| PRs aceitos (merge) | 4 (no upstream) |
| PRs aprovados aguardando merge | 1 ([#49](https://github.com/GovHub-br/gov-hub/pull/49)) |
| Commits da equipe nas entregas técnicas | 72 |
| Commits com coautoria registrada de colegas da equipe | 41 de 72 (57%) |
| DAGs de ingestão novas | 18 entidades do `contratos_gov` |

!!! info "Números de 01/12/2026"
    Os dados vêm das branches de trabalho e dos PRs no GitHub. O recorte está em [Metodologia dos números](apresentacao/metodologia.md).

## Por onde começar

- [O projeto](apresentacao/projeto.md): o que é o Gov Hub, o que é o
  Contratos.gov.br e o que a equipe construiu.
- [Sprints](apresentacao/sprints/index.md): cada sprint, com as issues
  planejadas, executadas ou não, e os PRs submetidos e aceitos.
- [Equipe e métricas](apresentacao/equipe.md): commits e issues por membro,
  individuais e em par, e PRs submetidos e aceitos.
- [Organização da equipe](apresentacao/organizacao.md): as decisões de como
  nos organizamos.
- [Dificuldades](apresentacao/dificuldades.md): o que travou o projeto e como
  lidamos com isso.
