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

O grupo 3 adiou as medições de arquivos e terceirizados e consultou o
código-fonte público do Comprasnet Contratos para identificar os campos.
Em 01/12, a API voltou a responder. O grupo conferiu os anexos contra a raw
e registrou uma falha na gravação de um campo nulo no Postgres.
A amostra de terceirizados confirmou os 19 campos previstos e a unicidade de
`id`, o que permitiu habilitar a DAG no PR.
[Medição de arquivos](https://github.com/CADU110/gov-hub/blob/944cba1878f9eb6035d1fe27b9ae656ea9af522a/docs/notas/contratos-gov-ingestao.md) · [PR de arquivos](https://github.com/GovHub-br/gov-hub/pull/85) · [PR de terceirizados](https://github.com/GovHub-br/gov-hub/pull/84)

O grupo 4 também não conseguiu resposta em 24 e 25/11 e usou o mesmo
código-fonte para as despesas acessórias.

## Dados da fonte diferentes do que o catálogo previa

- O mesmo `id` de empenho aparece em vários contratos (a fonte usa uma tabela
  de vínculo), o que forçou a troca da chave primária.
- Valores monetários chegam como texto em formato brasileiro
  (`"7.532.888,13"`), e campos terminados em `_id` trazem rótulo de texto em
  vez de código.
- Ocorrências vieram vazias nas amostras documentadas. Em 01/12, a consulta
  de despesas acessórias em 500 contratos encontrou um registro, com
  descrição `TESTE` e valor `1,00`. Ele confirmou o formato, e a unicidade de
  `id` segue pendente de validação.
  Para domicílio bancário, em 01/12, um dos 40 contratos consultados retornou
  dados e permitiu confirmar o formato. A unicidade da chave segue pendente de
  validação. [Medição de domicílio bancário](https://github.com/CADU110/gov-hub/commit/8427361e16cc9b9a13d8a494ff250817de1915b3)
- Várias entidades têm dado pessoal (nome, CPF mascarado, e-mail, telefone).
  A classificação no catálogo foi revista e um teste garante que o log da DAG
  não expõe valores do payload.

## Fila de revisão no upstream

Em 01/12, dos 21 PRs que a equipe abriu no upstream, 4 já tinham merge.
Entre os 17 abertos, o #49 estava aprovado, o #50 tinha mudanças solicitadas
e 15 aguardavam aprovação. Em alguns PRs, a revisão automática do Copilot não
rodou porque a cota de quem a pediu tinha acabado.

Em 01/12, apenas a [issue #17](https://github.com/GovHub-br/gov-hub/issues/17)
estava fechada. Enquanto os PRs esperam, a `main`
avança e eles entram em conflito (o [#55](https://github.com/GovHub-br/gov-hub/pull/55) chegou a ficar 40 commits atrás).

**Como lidamos:** revisão cruzada entre grupos para manter os PRs sem conflito
(ver [Organização](organizacao.md)) e a ordem de merge combinada com o
revisor.

## Dependência entre grupos e branches empilhadas

A cadeia de DAGs tem dependência real: contratos dependem de UGs,
sub-recursos dependem de contratos. Na sprint 1, o grupo 3 precisou esperar o
grupo 2. Depois, as branches dos sub-recursos foram empilhadas: o PR de
arquivos ([#85](https://github.com/GovHub-br/gov-hub/pull/85)), aberto contra
a `main`, mostra 25 arquivos e cerca de 3.800 linhas, das quais só quatro
eram da issue.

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

**Como lidamos:** PR interno no fork para integrar o trabalho entre grupos e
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
