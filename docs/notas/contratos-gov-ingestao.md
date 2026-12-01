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

Os demais sub-recursos (#20 a #33) ainda não foram medidos dessa forma.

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

### Ocorrências: `id` sozinho, estrutura vista só no código-fonte

`GET /api/contrato/{contrato_id}/ocorrencias` responde sem token, em lista, sem
paginação nem filtro de data. A `contrato_ocorrencia_ingest_dag` faz uma chamada
por contrato do escopo, e o recorte temporal fica para a Silver, pelo campo
`data`.

Nenhuma ocorrência real foi observada. Todas as chamadas das três amostras
abaixo responderam `200 []`, sem erro HTTP:

| Data | Amostra | Chamadas | Com ocorrência |
|---|---|---|---|
| 2026-11-16 | contratos da UG 201057 (órgão 46000) | 40 | 0 |
| 2026-11-17 | DagRun manual da DAG no compose, escopo local no órgão 17000, `INGEST_MAX_CONTRATOS=50`, 2 blocos | 50 | 0 |
| 2026-11-17 | sondagem com o cliente da DAG: sorteio de 220 contratos ativos e 80 inativos da raw local (órgãos 17000, 11000, 02000 e 13000), intervalo mínimo de 1 segundo entre chamadas, sem retentativa | 300 | 0 |

As contagens não devem ser somadas como contratos distintos: 18 dos 50
contratos da DagRun também estão entre os 300 da sondagem, conferido pelos ids
registrados nas duas execuções.

Sem dado real, a estrutura foi conferida no código-fonte público
(`Contratoocorrencia::ocorrenciaAPI`, em gitlab.com/comprasnet/contratos) e no
schema `Ocorrencias` da spec OpenAPI. Daí as decisões da DAG:

- a chave primária é só `id`. Na migration, `id` é a chave da tabela
  `contratoocorrencias`, e a consulta filtra por `contrato_id` direto nessa
  tabela, sem a tabela de vínculo que faz o mesmo empenho aparecer em vários
  contratos. É evidência de código, não de dado: a unicidade ainda precisa ser
  confirmada numa ocorrência real;
- o payload traz `contrato_id`, conferido contra a URL no cliente e de novo na
  DAG. Divergência, linha sem `id` ou `id` repetido com conteúdo diferente
  interrompem a execução antes da escrita; cópia idêntica é descartada com
  aviso, porque o upsert do `warehouse` recusa a mesma chave duas vezes no mesmo
  comando;
- `arquivos` é lista de objetos: vai como JSON no `warehouse` e como objeto
  nativo no `object_storage`;
- a entidade é classificada como `pessoal`. O payload identifica quem registrou
  a ocorrência (nome completo e CPF parcial, pela mesma função de mascaramento
  usada em `contrato_preposto` e `contrato_responsavel`) e traz o e-mail do
  preposto notificado.

Como nenhuma chamada devolveu linha, nada foi gravado:
`contratos_gov.raw_contrato_ocorrencia` não existe no `warehouse` local
(conferido em 2026-11-17), e a Bronze não tem o que ler. É o esperado: a tabela
só nasce na primeira execução que encontrar ocorrência, e o `validate` registra
a ausência no log em vez de falhar. O caminho não vazio é coberto só pelos
testes unitários, com fixture sintética montada a partir dos exemplos da
OpenAPI.

Fica para a homologação, na primeira ocorrência real: confirmar que `id` não se
repete entre contratos, comparar a raw com a API na mesma data (`contrato_id`,
`dt_ingest` e os campos do payload), conferir a forma de `arquivos` e a
classificação, e repetir a execução para verificar que o upsert não duplica
linhas.

### Domicílio bancário: objeto por contrato, chave `contrato_id`

`GET /api/contrato/{contrato_id}/domiciliobancario` responde sem token, sem
paginação nem filtro de data, mas foge das convenções dos demais sub-recursos
em dois pontos, e a `contrato_domicilio_bancario_ingest_dag` (issue #33) não
copia a de ocorrências neles:

- **a resposta de sucesso é um objeto, não lista.** O texto da feature #15 e da
  issue #33 previa "resposta sempre em lista"; o schema `DomicilioBancario` da
  spec OpenAPI e o código-fonte
  (`ContratoController::operacoesDomicilioBancarioPorContrato` e
  `formataOperacoesDomicilioBancario`, em gitlab.com/comprasnet/contratos)
  descrevem um objeto `{unidade_gestora, contrato_id, contrato,
  domiciliosbancarios: [...]}`, em que cada elemento da lista é uma operação
  AntecipaGov (`id`, `situacao`, `banco`, `agencia`, `conta_bancaria`,
  `codigo_operacao_credito`, `data_registro`, `updated_at`);
- **a ausência é 404, com duas mensagens.** "Contrato sem domicílio bancário
  registrado pelo AntecipaGov." quando o contrato não tem operação, e "Contrato
  não localizado." quando o contrato não existe (inclusive apagado, porque o
  modelo usa *soft delete*).

Até esta issue, o cliente tratava qualquer 404 desse endpoint como vazio e
degradava para `[]` toda resposta que não fosse lista. Com o formato
documentado, um contrato **com** domicílio seria gravado como "sem domicílio",
sem erro nem aviso. O cliente ganhou `consultar_domicilio_bancario`, que
devolve o objeto como veio ou `None`; `listar_subrecurso` passou a recusar o
recurso.

Sondagem de **2026-11-17**, entre 21:25 e 21:27 (UTC−3), sem gravação, com
`httpx` direto (sem retentativa) e intervalo mínimo de 1 s entre chamadas. A
sondagem registrou só a forma das respostas, sem nenhum valor bancário:

| Amostra | Chamadas | Resultado |
|---|---|---|
| 30 ativos e 10 inativos da raw local (órgãos 17000, 11000 e 02000), sorteio determinístico por `md5(id)` | 40 | todas `404` "sem domicílio", 0,54–0,86 s (mediana 0,84 s) |
| id inexistente (`999999999`) | 1 | `404` "Contrato não localizado." |
| `/api/contrato/id/{id}`, um contrato por UG local | 10 | `200`, sem o campo `utiliza_antecipagov` |

Nenhuma resposta `5xx`, nenhum timeout, nenhuma retentativa; 51 chamadas em
90,5 s no total. Uma DagRun local da DAG, logo depois (abaixo), consultou mais
50 contratos, dos quais 2 já estavam na sondagem: 88 contratos distintos, todos
sem domicílio. A amostra é pequena e concentrada em poucos órgãos, e não diz
nada sobre a frequência de domicílios no órgão 46000.

#### Por que o 404 era a única resposta (investigação de 2026-12-01)

A orientação foi descartar credencial, licença ou convênio vencido antes de
aceitar o 404 como ausência real. Não é o caso:

- **a rota é pública e o 404 é de negócio.** Em `routes/api.php`, o
  `GET /contrato/{contrato_id}/domiciliobancario` fica no grupo sem middleware de
  autenticação, e `operacoesDomicilioBancarioPorContrato` só devolve "Contrato
  sem domicílio bancário registrado pelo AntecipaGov." depois de achar o
  contrato e encontrar vazia a relação `antecipagovs()` (tabela
  `contrato_antecipagov`). Falha de acesso seria `401`/`403`. Quem grava nessa
  tabela é a plataforma AntecipaGov, pelos `POST /api/antecipagov/*` com JWT, e
  não o consumidor da API aberta. O repositório
  `gitlab.com/comprasnet/contratos` passou a exigir login. A leitura foi feita
  no espelho público `gitlab.com/load-test3/comprasnet-contratos-464`, commit
  `39152e2` de 2026-10-09;
- **a amostra de 2026-11-17 não tinha órgão aderente.** A raw local só tem
  Judiciário e Legislativo (17000 CNJ, 11000 STJ, 02000 Senado, 13000 Justiça
  Militar, 03000 TCU, 10000 STF). O AntecipaGov atende contratos de órgãos
  aderentes: os do SISG e, desde jun/2025, os de fora do SISG que aderirem
  (IN SEGES/MGI nº 82/2025). O cabeçalho por UG traz
  `contratante.orgao.unidade_gestora.utiliza_antecipagov`. Consultada uma UG de
  cada órgão da raw local, todas vieram `"Não"`, menos a da Justiça Militar,
  que não estava na sondagem;
- **com órgão aderente, o domicílio aparece.** 40 contratos ativos do MEC
  (26000): os 30 de maior `valor_global` em Mão de Obra, Serviços e Serviços
  de Engenharia, mais 10 por `md5(id)`. Resultado: 39 `404` "sem domicílio" e
  1 `200` (contrato 642828, Mão de Obra, UG 150002 com
  `utiliza_antecipagov = "Sim"`, 1 operação "Registrado" com `data_registro`
  em 2026). Operação registrada em 2026 mostra que a integração continua
  gravando. O objeto passou por `ClienteContratosGov.consultar_domicilio_bancario`
  sem ajuste: `contrato_id` inteiro; `unidade_gestora`, `contrato`, `banco`,
  `agencia`, `conta_bancaria` e `codigo_operacao_credito` como texto; `id`
  inteiro. Só a forma foi registrada, nenhum valor bancário.

Problemas da fonte encontrados no caminho, levados ao suporte do
Contratos.gov.br: `docs/api-docs.json` responde `404` com "cannot be
generated", e `GET /api/contrato/orgao/46000` (MGI) fecha a conexão sem
resposta depois de cerca de 33 s (duas tentativas, curl código 52). Na mesma
hora, o órgão 26000 respondeu normalmente (1.459 contratos, 4 MB).

Daí as decisões da DAG:

- **granularidade: uma linha por contrato**, com o objeto da fonte inteiro e
  `domiciliosbancarios` como JSON no `warehouse` (`json_fields`; sem ele, o
  cliente de banco gravaria o `repr` Python da lista) e como lista de struct no
  `object_storage`. Nada é achatado nem explodido na raw, e a Silver explode a
  lista;
- **chave primária `contrato_id`**, e não `id`. O `id` da lista é o da operação
  na tabela `antecipagov`, ligada aos contratos por `contrato_antecipagov`, sem
  restrição de unicidade, e o registro de uma operação recebe `id_contrato` como
  *array* (`RegistrarAntecipagovRequest`, `AntecipaGovTrait::salvarRequest`): a
  mesma operação pode aparecer em vários contratos, como os empenhos. Com `[id]`,
  o upsert reduziria esses vínculos a uma linha. Com `[contrato_id]`, a
  reexecução troca o objeto inteiro, e uma operação removida na fonte não sobra
  na raw do `warehouse`. Na Silver, a linha explodida tem chave
  `(contrato_id, id)`;
- **"Contrato não localizado."** é contado e avisado com os ids, sem derrubar o
  bloco: no `object_storage` a raw de cabeçalhos é append-only, e um contrato
  apagado na fonte continuaria nela para sempre. Se **nenhum** contrato da
  execução for localizado, o `validate` falha, porque isso indica raw e API de
  ambientes diferentes. Qualquer outro 404, `5xx`, `401`, `429` ou timeout
  esgotado falha a task;
- **operação repetida** com conteúdo idêntico é mantida e contada (a raw guarda
  o objeto da fonte, e o vínculo aceita o mesmo par duas vezes); o mesmo `id` com
  conteúdo diferente falha antes da escrita;
- **texto continua texto**: `banco`, `agencia`, `conta_bancaria`,
  `codigo_operacao_credito` e `unidade_gestora` são `string` na OpenAPI, os
  quatro primeiros são colunas de texto nas migrations de `domicilio_bancarios`
  e `antecipagov`, e nenhuma etapa da ingestão os converte; zeros à esquerda
  chegam à raw;
- **classificação `pessoal`**: banco, agência e conta são do fornecedor, que
  pode ser pessoa física (30 dos 1.718 contratos das raws locais de ativos e
  inativos têm `fornecedor_tipo = FISICA`).

DagRun local em **2026-11-17**
(`manual__2026-11-18T00:36:12.205324+00:00`), com `RAW_BACKEND=warehouse`,
`INGEST_MAX_CONTRATOS=50` e a Variable de escopo apontada temporariamente para
o órgão 17000 (removida depois; ela não existia): 906 contratos no escopo, 50
depois do limite (28 ativos e 22 inativos), 2 blocos, 4 task instances em
`success` em cerca de 1 min 40 s, 50 chamadas na primeira tentativa, 50
respostas "sem domicílio" e nada gravado. `contratos_gov.raw_contrato_domicilio_bancario`
não foi criada, o que é esperado.

Como a amostra de 2026-11-17 não devolveu domicílio, o caminho não vazio foi
exercitado de duas formas, sempre com payload **sintético** (estrutura da
OpenAPI, valores bancários fictícios). O caso real de 2026-12-01 confirmou só o
formato da resposta, pelo cliente, sem gravar:

- testes unitários, nos dois backends (`test_contrato_domicilio_bancario_ingest_dag.py`);
- `write_raw` contra o Postgres real do compose, num schema descartável
  (`tmp_issue33_validacao`, removido no fim): todas as colunas `text`, índice
  único em `contrato_id`, a mesma gravação repetida manteve 1 linha (com
  `dt_ingest` atualizado), uma operação nova no mesmo contrato manteve 1 linha
  com 2 operações, e outro contrato criou a 2ª linha; zeros à esquerda
  preservados em `unidade_gestora` e dentro do JSON.

Formato de objeto e tipos dos campos estão confirmados (2026-12-01, acima).
Fica para a homologação, na primeira carga com domicílio: conferir se o mesmo
`id` de operação aparece em mais de um contrato, comparar a raw com a API na
mesma data (`contrato_id`, `dt_ingest` e a lista), confirmar a classificação, e
repetir a execução para verificar que o upsert não duplica linhas.

Uma possibilidade, agora com indício: o cabeçalho por UG traz
`contratante.orgao.unidade_gestora.utiliza_antecipagov` (`"Sim"`/`"Não"`), que
`achatar_contrato` hoje descarta. Os 88 contratos sem domicílio eram de UGs com
`"Não"`, e o único domicílio achado é de UG com `"Sim"`. Se só UGs com `"Sim"`
tiverem domicílio, a DAG poderia consultar apenas os contratos delas e cortar
quase todas as chamadas. O indício não prova a regra: o endpoint não filtra
pela flag, e uma UG que a desligou pode manter operações antigas. A pergunta
foi ao suporte. Isso muda a ingestão de cabeçalhos e fica fora do escopo da #33.

Para validar localmente, a raw precisa de contratos de UG com
`utiliza_antecipagov = "Sim"`. Com o limite padrão do compose, a raw pode ficar
só com Judiciário e Legislativo, e todo contrato responde 404 "sem domicílio",
sem indicar defeito.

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
- **Estrutura das entidades da Fase 4.** `contrato_terceirizado` e
  `contrato_despesa_acessoria` vieram vazias em toda a amostra: a chave
  primária declarada no catálogo para elas é hipótese, a confirmar ao
  implementar a DAG. `contrato_ocorrencia` e `contrato_domicilio_bancario` já
  têm DAG, com a estrutura e a chave (`[id]` e `[contrato_id]`) fundamentadas
  no código-fonte e na OpenAPI (ver "Ocorrências" e "Domicílio bancário",
  acima). O formato do domicílio foi confirmado num caso real em 2026-12-01;
  falta confirmar a chave dos dois e a estrutura da ocorrência em dado real, na
  homologação.