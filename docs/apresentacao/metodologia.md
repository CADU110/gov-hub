# Metodologia dos números

Os números deste site foram levantados pela API do GitHub (`gh`) em
**30/11/2026**.

## Issues

- Issues [#15](https://github.com/GovHub-br/gov-hub/issues/15) a [#33](https://github.com/GovHub-br/gov-hub/issues/33) do [GovHub-br/gov-hub](https://github.com/GovHub-br/gov-hub/issues),
  com a distribuição por trio combinada pela equipe.
- "Executada" significa que a DAG da entidade existe numa branch da equipe,
  com teste. "Parcial" significa que falta parte do critério de aceite da
  issue (no nosso caso, a medição contra a API).
- Uma issue só aparece como fechada no GitHub quando o PR entra na `main` do
  upstream.

## Pull requests

- **Submetidos:** PRs abertos por membros da equipe no upstream
  ([GovHub-br/gov-hub](https://github.com/GovHub-br/gov-hub/pulls)) e PRs
  internos do fork ([CADU110/gov-hub](https://github.com/CADU110/gov-hub/pulls)).
- **Aceitos:** PRs com merge.
- Contam também os PRs fora das issues ([#35](https://github.com/GovHub-br/gov-hub/pull/35), [#50](https://github.com/GovHub-br/gov-hub/pull/50), [#51](https://github.com/GovHub-br/gov-hub/pull/51), [#61](https://github.com/GovHub-br/gov-hub/pull/61)).

## Commits

- **Fonte:** os commits de todos os PRs da equipe (upstream e fork) e de todas
  as branches do fork.
- **Merges não contam.**
- **Um commit, uma contagem:** como as branches são empilhadas e rebaseadas,
  o mesmo commit aparece em várias branches com hashes diferentes. Ele é
  identificado por autor, data de autoria e assunto, e conta uma vez.
- **Individual:** commit sem `Co-authored-by`.
- **Pareado:** commit com `Co-authored-by` de outro membro. Conta para o
  autor (coluna "pareados (autor)") e para cada coautor (coluna "pareados
  (coautor)").
- Membros que commitaram com mais de um nome ou e-mail foram unificados pelo
  login do GitHub.
- Commits de checkpoint de ferramentas locais, que nunca foram enviados ao
  GitHub, não entram.

## Limitações

- Trabalho feito junto, mas commitado sem `Co-authored-by`, aparece como
  individual. É o caso do trio 3.
- Revisões de código, discussões e medições contra a API não aparecem na
  contagem de commits, embora tenham sido parte grande do trabalho.
