# Dificuldades

## A API não permite carga incremental

A API aberta do Contratos.gov.br não tem paginação, filtro por período nem
data de alteração no cabeçalho do contrato. Os 18 endpoints que filtram por
período exigem login (JWT) e respondem 401 sem ele.

**Efeito:** cada execução varre tudo. São cerca de 3.780 UGs, com até 733
contratos e 2 MB numa única resposta; detalhar todos os sub-recursos de
todos os contratos seria da ordem de milhões de chamadas.

**Como lidamos:** teste de carga para escolher a concorrência, agenda semanal
aos sábados fora da janela do Compras.gov.br e um escopo de órgãos
configurável (`contratos_gov_escopo_orgaos`, padrão só o MGI) para os
sub-recursos. A credencial JWT ficou como decisão em aberto, fora desta
feature.

## A API saiu do ar para a rede de desenvolvimento

Em 25 e 26/11, `contratos.comprasnet.gov.br` passou a resetar toda conexão
logo depois do TLS, de duas redes diferentes, inclusive na página inicial.

**Efeito:** o trio 3 não conseguiu fazer a medição contra a API que as issues
[#27](https://github.com/GovHub-br/gov-hub/issues/27) (arquivos) e [#30](https://github.com/GovHub-br/gov-hub/issues/30) (terceirizados) pedem.

**Como lidamos:** a estrutura do payload foi lida do código-fonte público do
Comprasnet Contratos; a medição ficou reproduzível por script e por teste de
integração, para ser refeita quando a API voltar; e a DAG de terceirizados
foi entregue desligada no `dag_selector` ([#84](https://github.com/GovHub-br/gov-hub/pull/84)).

## Dados da fonte diferentes do que o catálogo previa

- O mesmo `id` de empenho aparece em vários contratos (a fonte usa uma tabela
  de vínculo), o que forçou a troca da chave primária.
- Valores monetários chegam como texto em formato brasileiro
  (`"7.532.888,13"`), e campos terminados em `_id` trazem rótulo de texto em
  vez de código.
- Quatro entidades (terceirizados, despesas acessórias, ocorrências,
  domicílio bancário) vieram vazias em todas as amostras, então a chave
  primária delas é hipótese.
- Várias entidades têm dado pessoal (nome, CPF mascarado, e-mail, telefone).
  A classificação no catálogo foi revista e um teste garante que o log da DAG
  não expõe valores do payload.

## Fila de revisão no upstream

Dos 19 PRs que a equipe abriu no upstream, 4 tiveram merge até 30/11. Dos
outros 15, um está aprovado aguardando a ordem de merge e a maioria ainda
espera a primeira revisão. Em alguns PRs, a revisão automática do Copilot não
rodou porque a cota de quem a pediu tinha acabado.

**Efeito:** só 1 das 19 issues está fechada no GitHub, porque as issues fecham
quando o PR entra na `main` do upstream. Enquanto os PRs esperam, a `main`
avança e eles entram em conflito (o [#55](https://github.com/GovHub-br/gov-hub/pull/55) chegou a ficar 40 commits atrás).

**Como lidamos:** revisão cruzada entre trios para manter os PRs sem conflito
(ver [Organização](organizacao.md)) e a ordem de merge combinada com o
revisor.

## Dependência entre trios e branches empilhadas

A cadeia de DAGs tem dependência real: contratos dependem de UGs,
sub-recursos dependem de contratos. Na sprint 1, o trio 3 precisou esperar o
trio 2. Depois, as branches dos sub-recursos foram empilhadas, e o PR de
arquivos aberto contra a `main` mostraria 25 arquivos e cerca de 3.700
linhas, das quais só quatro eram da issue.

O quadro abaixo mapeia a dependência entre as issues:

<div class="miro-embed">
  <iframe
    src="https://miro.com/app/live-embed/uXjVHit7BLY=/?embedMode=view_only_without_ui&autoplay=true"
    title="Mapa de dependência entre as issues (Miro)"
    loading="lazy"
    allow="fullscreen; clipboard-read; clipboard-write"
    allowfullscreen></iframe>
</div>

[Abrir o quadro no Miro](https://miro.com/app/board/uXjVHit7BLY=/?share_link_id=984461225087){ target="_blank" rel="noopener" }

**Como lidamos:** PR interno no fork para integrar o trabalho entre trios e
ordem de merge registrada; os PRs que mostrariam diff inflado ficaram para
depois do merge do anterior.

## Ambiente local e CI

- As imagens do MinIO do compose precisaram ser trocadas ([#35](https://github.com/GovHub-br/gov-hub/pull/35) e [#50](https://github.com/GovHub-br/gov-hub/pull/50)).
- O `cliente_postgres` do framework transformava inteiro em `44.0` e nulo no
  texto `'NaN'`, o que fazia testes de integração falharem ([#51](https://github.com/GovHub-br/gov-hub/pull/51)).
- Uma mudança na imagem do GitHub Actions quebrou um teste de e-mail e,
  com ele, o CI de todo PR novo ([#61](https://github.com/GovHub-br/gov-hub/pull/61)).
- Um teste do `dag_discovery` dependia do tempo de modificação do arquivo;
  foi ajustado na branch de itens para forçar um novo `mtime`.
