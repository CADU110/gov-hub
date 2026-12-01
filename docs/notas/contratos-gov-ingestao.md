# Ingestão do Contratos.gov.br — decisões operacionais

Registro das decisões que a fundação da ingestão (issue #15) precisa fixar antes
da primeira DAG, e da medição que as fundamenta. Não é um ADR: aqui não se
decide arquitetura, decide-se **como operar** a ingestão de um sistema dentro da
arquitetura que os ADRs já definiram. O que está aqui é o que as issues filhas
(#16 a #33) consomem como dado de entrada.

Levantamento e medições feitos em **2026-09-21**, contra a API de produção.

## Por que a varredura é o problema

A API aberta do Contratos.gov.br não tem paginação, não tem filtro por período e
não tem `updated_at` no cabeçalho do contrato. Os 18 endpoints que filtram por
`dt_alteracao_min/max` exigem JWT de usuário e respondem 401 sem token. A
consequência é que **não existe carga incremental**: cada execução varre tudo.

São 3.781 unidades gestoras e 599 órgãos. Cada UG devolve todos os seus
contratos numa resposta só — de 1 a 733 contratos, até 1,98 MB. Detalhar os
sub-recursos de todos os contratos de todas as UGs seria da ordem de milhões de
chamadas, o que está fora de questão; daí o escopo de detalhamento mais abaixo.

## Teste de carga

Feito com `scripts/contratos_gov/teste_carga.py`, amostra de 30 UGs sorteadas
com semente fixa (a mesma amostra em todos os níveis, senão a comparação mediria
o tamanho das UGs sorteadas em vez da concorrência):

```
uv run python -m scripts.contratos_gov.teste_carga --ugs 30 --concorrencias 1,2,4
```

| Concorrência | UGs | Erros | Total (s) | UG/s | p50 (s) | p95 (s) | máx (s) | MB |
|---|---|---|---|---|---|---|---|---|
| 1 | 30 | 0 | 87,8 | 0,34 | 0,69 | 22,34 | 22,49 | 13,1 |
| 2 | 30 | 0 | 59,7 | 0,50 | 0,71 | 22,05 | 34,00 | 13,1 |
| 4 | 30 | 0 | 31,7 | 0,95 | 0,80 | 20,26 | 23,03 | 13,1 |

Leitura: **zero erro em todos os níveis**, e a mediana por UG praticamente não se
move de 1 para 4 (0,69 s → 0,80 s). A API não deu sinal de degradação, e o ganho
de 1 para 4 é quase linear (2,8x). A distribuição é muito assimétrica — mediana
abaixo de 1 s e p95 acima de 20 s —, o que era esperado: poucas UGs concentram a
maior parte do volume.

### Decisão: concorrência 4

`max_active_tis_per_dag=4` nas DAGs que varrem por UG (#18, #19), mesmo valor já
usado nas DAGs do `compras_gov` contra a API pública. Extrapolando 0,95 UG/s, a
varredura completa das 3.781 UGs fica em **cerca de 1h10**, contra as 3h do
sequencial.

**Concorrência acima de 4 não foi medida.** Subir sem medir de novo é ir além da
evidência que existe: o teste cobriu 30 UGs de 3.781, e o comportamento da API
sob varredura completa continua não observado. A primeira varredura completa
deve ser acompanhada, e o resultado, registrado aqui.

## Horários

O `compras_gov` ocupa 01:00–07:00 (ARP às 06:00 e 07:00) e o
`mgi_transform_dag` roda às 06:00. As DAGs do `contratos_gov` ficam fora dessa
janela inteira, para não disputar rede com a ingestão existente nem atrasar a
transformação:

| DAG | Frequência | Horário |
|---|---|---|
| `unidade_contratante_ingest_dag` | diária | 22:00 |
| `orgao_contratante_ingest_dag` | diária | 22:10 |
| `contrato_ativo_ingest_dag` | semanal (sáb) | 08:00 |
| `contrato_inativo_ingest_dag` | semanal (sáb) | 10:00 |
| sub-recursos (`contrato_*`) | semanal (sáb) | a partir das 12:00, escalonados de 30 em 30 min, na ordem das fases da issue #15 |

As enumerações são diárias porque são baratas (uma chamada cada, poucos KB) e é
delas que sai a lista de UGs da varredura. Os cabeçalhos e os sub-recursos são
semanais porque não há como saber o que mudou: sem carga incremental, aumentar a
frequência multiplica o custo sem aumentar a informação.

O sábado é deliberado: a varredura de cabeçalhos leva mais de uma hora, os
sub-recursos vêm depois dela, e assim a cadeia inteira termina com folga antes da
janela do `compras_gov` no domingo de madrugada.

## Contratos inativos: UG vazia é a regra

Amostra de 12 UGs sorteadas (semente 1) contra
`/api/contrato/inativo/ug/{codigo}`, em **2026-10-07**, de um total de 3.786
UGs:

| UGs | Com inativo | Vazias | Contratos | `id` repetido |
|---|---|---|---|---|
| 12 | 4 | 8 | 100 | 0 |

O formato é o mesmo do cabeçalho ativo, com `situacao: "Inativo"` e
`justificativa_inativo` preenchida (ex.: `"Rescindido"`). Como dois terços das
UGs não têm inativo, a `contrato_inativo_ingest_dag` não pode reprovar uma
execução sem nenhum contrato da mesma forma que a de ativos faz: com as 10 UGs do
`INGEST_MAX_UGS` local, isso aconteceria por acaso em cerca de 2% das execuções.
A DAG só trata o zero como anomalia da fonte a partir de **50 UGs varridas**,
onde a chance de todas virem vazias por acaso é da ordem de 1e-9.

O mesmo `id` aparece em `raw_contrato_ativo` e em `raw_contrato_inativo` quando o
contrato é inativado entre duas varreduras. A Silver que unifica as duas precisa
deduplicar por `id` **entre** as duas raws, pelo `dt_ingest`.

### Cobertura: UG só com contrato inativo fica de fora

A varredura parte da raw de `unidade_contratante`, isto é, de
`/api/contrato/unidades`. Numa segunda amostra, de 60 UGs dessa lista
(sorteio com semente 7, em **2026-10-07**), as 59 que responderam ao endpoint
de ativos tinham pelo menos um contrato ativo; a 60ª excedeu 180 s nele. A lista
se comporta, então, como lista de UGs **com contrato ativo**, e uma UG cujos
contratos estão todos inativos não é alcançada.

A primeira versão aceita essa lacuna. Fechá-la pede outra fonte de UGs (a issue
#19 propõe `compras_gov.uasg`), o que cria dependência entre sistemas e
multiplica as chamadas por UGs que, na maioria, não têm contrato nenhum. O
tamanho da lacuna ainda não foi medido; isso fica para quando a raw de
`compras_gov.uasg` estiver disponível para comparar as duas listas.

A mesma amostra mostrou menos UGs vazias de inativo do que a de 12: 17 das 60
(28%), contra 8 das 12. Com menos UGs vazias, a chance de uma varredura vir
inteira vazia por acaso só diminui, então o limiar de 50 UGs continua
conservador.

## Escopo de detalhamento dos sub-recursos

Detalhar todos os contratos a cada execução não é viável. O escopo é
parametrizado pela Variable do Airflow **`contratos_gov_escopo_orgaos`**, uma
lista de códigos de órgão:

```json
["46000"]
```

As DAGs de sub-recurso (#20 a #33) leem essa Variable, filtram na raw os
contratos cujas UGs pertencem a esses órgãos e só detalham esses. O default é o
MGI, único órgão consumidor hoje.

No compose, `INGEST_MAX_UGS=10` limita os cabeçalhos (#18 e #19). As dez
primeiras UGs por código não incluem o MGI; portanto, numa raw local recém-criada,
a DAG de empenhos (#22) falha corretamente por não encontrar contratos do órgão
46000. Para validá-la, ingira primeiro cabeçalhos de uma UG do MGI (por exemplo,
201057) nas duas raws ou ajuste **somente no ambiente de teste** a Variable de
escopo para um órgão presente na amostra. Nenhuma dessas escolhas altera o
escopo padrão de homologação ou produção.

**Para ampliar**: acrescente o código do órgão à Variable. O custo cresce com o
número de contratos dos órgãos incluídos, não com o número de órgãos — um órgão
com muitos contratos pesa mais que vários pequenos. Antes de incluir um órgão
grande, vale medir quantos contratos ele tem (`contrato_ativo` já na raw) e
estimar: uma chamada por contrato por sub-recurso.

O resolvedor dessa Variable é `airflow/helpers/contratos_gov_scope.py`, escrito
com a primeira DAG de sub-recurso (#22). Ele valida a lista e une os `id` de
`contrato_ativo` e `contrato_inativo` dos órgãos no escopo; as demais DAGs de
sub-recurso reutilizam as mesmas duas funções.

### Empenhos: o `id` não identifica a linha sozinho

A issue #22 registrou `id` como chave de `contrato_empenho`, com base em
contratos olhados um a um. Medição de **2026-10-08** em 80 contratos ativos da
UG 201057 (órgão 46000), contra `GET /api/contrato/{contrato_id}/empenhos`:

| Contratos | Com empenho | Linhas | `id` distintos | `id` em mais de um contrato | Linhas repetidas no mesmo contrato |
|---|---|---|---|---|---|
| 80 | 24 | 3.205 | 1.627 | 715 | 13 (12 no contrato 93055, 1 no 212249) |

O `id` é o da nota de empenho, e a fonte vincula a mesma nota a vários
contratos: o empenho 13243362 aparece nos contratos 2289, 212249, 213150,
223657, 226366 e 227024. No código da fonte
(`ContratoController::empenhosPorContratoId`, em gitlab.com/comprasnet/contratos)
a consulta parte da tabela de vínculo `contratoempenhos` e devolve
`empenho->id`, sem restrição de unicidade no vínculo.

Daí duas decisões na `contrato_empenho_ingest_dag`:

- a chave primária é `(contrato_id, id)`. Com `id` sozinho, o upsert do backend
  `warehouse` reduziria os 3.192 vínculos distintos da amostra a 1.627 linhas e
  deixaria em cada uma o `contrato_id` do último contrato lido;
- linha idêntica repetida dentro do mesmo contrato é descartada antes da
  escrita, com aviso no log. O contrato 93055 devolveu 563 linhas para 551 ids,
  e as 13 linhas repetidas da amostra eram cópias exatas. Mesmo `id` com
  conteúdo diferente no mesmo contrato continua sendo erro.

Conferido no backend `warehouse` com as mesmas 80 chamadas: 3.192 linhas na
raw, 3.192 pares `(contrato_id, id)` distintos, nenhum par da API faltando, e a
mesma contagem depois de uma segunda execução.

Itens e cronograma foram medidos depois (seções abaixo); os demais sub-recursos
(#20 a #33) ainda não foram medidos dessa forma.

### Itens: `id` sozinho, objeto de data e histórico aninhado

`GET /api/contrato/{contrato_id}/itens` responde sem token, em lista, sem
paginação nem filtro de data. Ao contrário dos empenhos, o payload já traz
`contrato_id` (como número); a `contrato_item_ingest_dag` compara esse valor
com o da URL em toda linha e falha antes da escrita se divergirem.

Medição de **2026-10-12** em 50 contratos do órgão 17000 (escopo local; o
padrão é 46000), com `INGEST_MAX_CONTRATOS=50` no compose:

| Contratos | Com item | Linhas | `id` distintos | `id` em mais de um contrato |
|---|---|---|---|---|
| 50 | 50 | 147 | 147 | 0 |

Daí as decisões da DAG:

- a chave primária é só `id`, como o catálogo declara: na amostra, nenhum `id`
  de item apareceu em mais de um contrato. `id` repetido no mesmo lote
  interrompe a execução em vez de ser descartado, porque a repetição observada
  nos empenhos não apareceu nos itens e descartá-la esconderia o caso;
- `data_inicio_item` é objeto `{date, timezone_type, timezone}` (serialização
  do Carbon/PHP) e `historico_item` é lista de termos. Os dois são gravados
  como JSON no `warehouse` e como objetos nativos no `object_storage`, e a
  Silver converte a data e explode o histórico.

Particularidades do payload que a Silver precisa tratar (contrato 2289, mesma
data):

- `catmatseritem_id` e `tipo_id` chegam como **texto descritivo** (por exemplo,
  `"Serviço"`), não como código. O cruzamento com o catálogo de
  material/serviço do `compras_gov`, previsto no catálogo, não pode usar esse
  campo como está;
- `quantidade`, `valorunitario` e `valortotal` são strings com formatação
  brasileira (`"7.532.888,13"`);
- dentro de `historico_item`, o mesmo `contrato_historico_id` pode aparecer
  mais de uma vez com valores diferentes (235545, duas linhas de 2021-04-16 com
  `valor_unitario` 2,90 e 2,97). Ele não serve sozinho como chave da linha
  explodida.

Conferido no backend `warehouse`: 147 linhas na raw, 147 `id` distintos, igual
ao total que a DAG leu da API, amostra igual à API na mesma data (contrato
166513: 11 itens na raw e na API, com quantidade e valor unitário iguais),
`dt_ingest` e `contrato_id` preenchidos em toda linha, e a mesma contagem
depois de uma segunda execução. O `object_storage` (um Parquet por contrato,
com a data e o histórico preservados) é coberto por
`test_object_storage_preserva_data_e_historico_aninhados`.

### Cronograma: `id` sozinho, payload plano e contrato vazio frequente

`GET /api/contrato/{contrato_id}/cronograma` responde sem token (200), em
lista, sem paginação nem filtro de data. Como no item, o payload já traz
`contrato_id` (como número); a `contrato_cronograma_ingest_dag` compara esse
valor com o da URL em toda linha e falha antes da escrita se divergirem.

Medição de **2026-10-26** em 50 contratos do órgão 17000 (escopo local; o
padrão é 46000), com `INGEST_MAX_CONTRATOS=50` no compose:

| Contratos | Com cronograma | Linhas | `id` distintos | `id` em mais de um contrato | Maior cronograma |
|---|---|---|---|---|---|
| 50 | 40 | 566 | 566 | 0 | 84 parcelas (contrato 167445) |

Daí as decisões da DAG:

- a chave primária é só `id`, como o catálogo declara: na amostra, nenhum `id`
  de parcela apareceu em mais de um contrato. Parcela sem `id` ou `id` repetido
  no mesmo lote interrompe a execução, pelo mesmo motivo do item;
- cronograma vazio é comum (10 dos 50 contratos): conta como contrato vazio,
  não grava e não interrompe o bloco;
- as parcelas de um contrato vão numa escrita só;
- nenhum campo do payload é objeto ou lista, então `write_raw` é chamado sem
  `json_fields`.

Particularidades do payload que a Silver precisa tratar (mesma data):

- `valor` é string com formatação brasileira (`"288.988,93"`);
- `observacao` traz o objeto do termo e chega a 1.429 caracteres na amostra;
  vai para a raw sem truncamento;
- `mesref` e `anoref` chegam separados, como números. `vencimento` caiu no mês
  seguinte ao de referência em todas as 566 linhas (`mesref` 10/2019 →
  `vencimento` 2019-11-01), então o recorte por período precisa escolher qual
  dos dois usar: competência ou vencimento;
- `tipo` diz de qual instrumento vem a parcela (`Contrato`, `Termo Aditivo`,
  `Termo de Apostilamento`, `Empenho`, `Outros`), e `numero` é o número desse
  instrumento, não da parcela;
- `receita_despesa` e `retroativo` vieram constantes na amostra (`Despesa`,
  `Não`) e são texto, não booleano.

Conferido no backend `warehouse`: 566 linhas na raw e 566 `id` distintos, igual
ao total que a DAG leu da API. A amostra bate com a API na mesma data: o
contrato 167433 tem 35 parcelas na raw e na API, os mesmos `id` (51623150 a
51623186) e a mesma soma de `valor` (9.135.988,61). `dt_ingest` e `contrato_id`
estão preenchidos em toda linha, e a contagem se mantém depois de uma segunda
execução (o `dt_ingest` é atualizado pelo upsert). O `object_storage` (um
Parquet por contrato e por run, com a `observacao` inteira) é coberto por
`test_cada_contrato_tem_arquivo_proprio_no_object_storage`.

### Arquivos: `id` sozinho, só metadados

`GET /api/contrato/{contrato_id}/arquivos` é atendido por
`ContratoController::arquivosPorContratoId`, que lista a tabela
`contrato_arquivos` filtrando por `contrato_id` e por UG sem sigilo, e
serializa cada linha com `Contratoarquivo::arquivoAPI` (gitlab.com/comprasnet/
contratos, branch `master`, lido em **2026-11-25**). Os nove campos são `id`,
`contrato_id`, `tipo`, `processo`, `sequencial_documento`, `descricao`,
`path_arquivo`, `origem` e `link_sei`; nenhum é data, objeto ou lista.

Daí as decisões da `contrato_arquivo_ingest_dag`:

- a chave primária é só `id`: é a chave da própria `contrato_arquivos`, e cada
  linha dessa tabela tem um único `contrato_id`. Ao contrário dos empenhos, não
  há tabela de vínculo que repita o mesmo `id` em vários contratos;
- o payload já traz `contrato_id`; a DAG compara com o da URL em toda linha e
  falha antes da escrita se divergirem, como no item e no cronograma;
- contrato sem anexo (`200 []`) é a regra (62 dos 80 contratos da UG 201057,
  na medição abaixo): conta como contrato vazio e não interrompe o bloco;
- só a listagem é chamada: `path_arquivo` e `link_sei` seguem como texto, e o
  binário não é baixado (issue #27).

Particularidades que a Silver precisa tratar (código lido em 2026-11-25,
conferido contra o dado em 2026-12-01):

- `origem` é calculado a partir de `$this->arquivo`, atributo que o modelo não
  tem (o campo é `arquivos`). A comparação com `'0'` nunca é verdadeira, e o
  campo vem sempre `"SEI"`, mesmo para arquivo enviado pelo sistema: foram 63
  de 63 linhas na medição. Não use `origem`;
- `link_sei` veio vazio em **todas** as 63 linhas, inclusive nas de `tipo`
  `Contrato` e `Termo Aditivo`. Pelo código ele seria o indicador confiável de
  documento vindo do SEI, mas na amostra não distingue nada. Não dá para
  concluir daí que o campo é sempre nulo: a amostra cobre só duas UGs;
- `path_arquivo` é `APP_URL + '/storage/' + arquivos`, e `arquivos` tem cast
  para array no modelo, o que levantava a suspeita de caminho inválido se a
  coluna guardasse uma lista. Não aconteceu: nos 29 anexos dos contratos
  167433, 167445 e 2289, todo `path_arquivo` começa com
  `https://contratos.comprasnet.gov.br/storage/`, termina em `.pdf` e não tem
  `[` nem aspas. Veio preenchido em 63 de 63 linhas;
- o modelo usa `SoftDeletes`: anexo excluído some da API, mas continua na raw do
  backend `warehouse`, porque o upsert não apaga. A Silver não consegue
  distinguir anexo excluído de anexo antigo só pela raw.

Medição de **2026-12-01** contra `GET /api/contrato/{contrato_id}/arquivos`,
com `scripts/contratos_gov/medir_subrecurso.py`:

| Amostra | Contratos | Com anexo | Linhas | `id` distintos | `id` em mais de um contrato | Maior | Falhas |
|---|---|---|---|---|---|---|---|
| 167433, 167445, 2289 | 3 | 2 | 29 | 29 | 0 | 18 (contrato 167445) | 0 |
| UG 201057 (órgão 46000), 80 contratos ativos | 80 | 18 | 34 | 34 | 0 | 11 (contrato 2289) | 0 |

Nenhuma linha sem `id`, e o `contrato_id` do payload bateu com o da URL em todas,
o que confirma a chave primária só `id` e a checagem da DAG. Os nove campos
vieram planos, como o código indicava. `tipo` tem dez valores na amostra
(`Termo Aditivo`, `Outros Arquivos`, `Outras Publicações`, `Publicações DOU`,
`Termo Apostilamento`, `Garantia`, `Termo Referência`, `Contrato`,
`Planilha Custo`, `Termo Rescisão`).

No mesmo dia, `tests/integration/test_contrato_arquivo_flow.py` contra o
Postgres do compose e a API (`CONTRATOS_GOV_AMOSTRA` padrão: 167433, 167445,
2289): 5 passaram e 1 falhou. Passaram a reexecução sem duplicar no
`warehouse` (upsert por `id`, `dt_ingest` atualizado) e os quatro testes contra
a API: 200 em lista sem token, estrutura de nove campos planos, `id` único
entre contratos e raw igual à API na mesma data. Falhou
`test_colunas_chegam_como_vieram_da_fonte`, pelo `'NaN'` em `link_sei` descrito
em "Tipos no `cliente_postgres`", mais abaixo. O `make test-integration` não
chegou a rodar inteiro porque o pull da imagem do MinIO no quay.io respondeu
`401 UNAUTHORIZED`; o arquivo de teste foi rodado direto, já que só usa
Postgres e a API.

No compose, a seleção já tinha sido conferida antes: com o escopo local
`["17000"]`, `get_contract_blocks` leu 870 contratos das raws de ativos e
inativos e o `INGEST_MAX_CONTRATOS=50` os reduziu a 50, em 2 blocos — os mesmos
contratos das medições de item e cronograma.

Para refazer:

- `uv run python -m scripts.contratos_gov.medir_subrecurso arquivos --ug 201057
  --max 80 --distribuicao origem,tipo --preenchido link_sei,path_arquivo`
  imprime a tabela acima, a distribuição de `origem` e `tipo` e quantas linhas
  têm `link_sei` e `path_arquivo`. O script serve para qualquer sub-recurso por
  contrato e não imprime valores do payload além dos campos pedidos em
  `--distribuicao`;
- `make test-integration` roda o teste de integração. A parte da API faz skip
  quando a conexão falha; os contratos vêm de `CONTRATOS_GOV_AMOSTRA`.

A API ficou fora do ar antes dessa medição. Em **2026-11-25** e
**2026-11-26**, de duas redes diferentes, `contratos.comprasnet.gov.br` fechava
o handshake TLS, recebia a requisição inteira e respondia com `Connection was
reset`, sem um byte de resposta, inclusive em `/` e `/docs/api-docs.json`. Não
era DNS, porta nem TLS: o reset vinha do outro lado. Em 2026-12-01 a API
respondeu normalmente (200 em cerca de 1 s, nenhuma falha em 86 consultas), sem
nenhuma mudança do nosso lado. Não se sabe se foi instabilidade ou bloqueio
retirado; se o sintoma voltar, não há ajuste local a fazer.

### Sobre o código do MGI: 46000, não 48000

Na API do Contratos.gov.br, o órgão **46000** está presente na lista de órgãos
com contrato; **48000 não aparece**. Isso é evidência — não prova — para a
pendência registrada em `catalogo/publicacao/mgi.yml`, onde
`codigo_orgao: "48000"` está com `codigo_orgao_verificado: false` e um comentário
apontando justamente a ambiguidade entre os dois códigos.

Esta nota não altera aquele catálogo, que é de outro pipeline (publicação,
ADR-0019/0020). Fica o dado para quem for fechar a pendência.

## O que continua em aberto

- **Credencial JWT.** Decisão fora desta feature. Se aprovada, os 18 endpoints
  por período passam a valer, a carga vira incremental e a varredura cai de horas
  para minutos — o que tornaria obsoletas a concorrência e a frequência
  decididas aqui.
- **Comportamento sob varredura completa.** Nunca observado. Ver a ressalva da
  decisão de concorrência.
- **Estrutura das entidades da Fase 4.** `contrato_terceirizado`,
  `contrato_despesa_acessoria`, `contrato_ocorrencia` e
  `contrato_domicilio_bancario` vieram vazias em toda a amostra: a chave primária
  declarada no catálogo para elas é hipótese, a confirmar ao implementar a DAG.
- **Ordem de entrada dos PRs do épico.** As branches dos sub-recursos saem uma
  da outra, e não da `main`: a de arquivos carrega empenho, item e cronograma
  no histórico. Abrir o PR de arquivos contra a `main` agora mostraria ao
  revisor 25 arquivos e ~3.700 linhas inseridas, das quais só quatro são da
  issue #27. Enquanto as branches de baixo não entrarem, cada PR precisa ser
  rebaseado sobre a `main` depois do merge do anterior, na ordem das fases:
  inativo (#19), empenho (#22), item (#21), cronograma (#24), arquivos (#27).
  Rebasear antes disso só reescreve commits que já estão em PR aberto de outra
  pessoa.
- **Tipos no `cliente_postgres`.** O teste de integração
  `test_colunas_chegam_como_vieram_da_fonte` falha porque `link_sei` nulo chega
  ao warehouse como o texto `'NaN'`, efeito do `pandas.json_normalize` em
  `_flatten_data`. A causa não é a ingestão de anexos, e a correção já existe
  em `fix/cliente-postgres-tipos`. Ela fica fora da branch de arquivos de
  propósito: `airflow/plugins/` é do `@GovHub-br/oss` no CODEOWNERS e merece
  revisão própria, e trazer os commits para cá os duplicaria em dois PRs. O
  teste passa sem alteração quando aquele PR entrar.
