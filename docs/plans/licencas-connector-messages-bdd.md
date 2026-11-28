# Licenças — isolamento do conector: U6 (textos puros do grupo)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 REQ-R2 -->

Fonte: `DELTA-ISOLAMENTO-2026-11-28.md` (U6 textos separada de U5 parser e U7 entrada), `A2-CONSUMER-COMPLEMENTO.md` §4 (B2.7, T-01…T-19),
§5 (B3.5, T-20…T-22), §10 (`licencas_messages`) e §12.2 (M01–M12), `B-EXECUTION-CONTRACTS.md` §4 (janela única D2) e §5,
`RPC-COMPLEMENTO-CONTRATUAL.md` §1.4 (enum de esclarecimentos) e os tipos de `gateway/licencas_client.py` e `gateway/licencas_reply_parser.py`.
Baseline: `2bd0e5a1f` (U5). Esta unidade entrega **somente** os textos e a janela: não decide quem fala nem quando (B2.1, U7), não envia (U7/U8),
não cobra (U8), não tem ciclo (U9) nem serviço (U10); não cria consumidor, não ativa nada, não toca produção, rede, credencial, cron nem mensagem.

**Decisão do owner lida (28/11/2026), G5:** isolamento do grupo com administrativo mantido; root/agente administrativo pode ler. Sem isolamento
universal e sem autorização de credenciais. Este módulo não tem segredo nem E/S, então a decisão não o altera. Produção continua bloqueada pelos
gates backend B2, principals/policies, A1/manifesto, janela D2 e prova ponta a ponta.

## Arquivos (exatamente três, todos novos)

| Arquivo | Papel |
|---|---|
| `gateway/licencas_messages.py` | `delivery_window_open`, `render_applied`, `render_applied_plain`, `render_clarification`, `render_not_recorded`, `render_summary`, `render_query_unavailable`, `MessageError`, `MAX_OUTBOUND_CHARS` |
| `tests/gateway/test_licencas_messages.py` | 194 testes (66 funções) com `AppliedReceipt`/`FollowupItem`/`ParsedReply` reais, calendário e `zoneinfo` reais, textos esperados literais do contrato |
| `docs/plans/licencas-connector-messages-bdd.md` | Este documento |

Nenhum arquivo existente foi alterado. Os tipos vêm do cliente (`AppliedReceipt`, `ClarificationReason`, `FollowupItem`, `ScheduledContact`,
`OperationalStatus`, `RiskLevel`) e do parser (`DateStatus`, `NoCommand`, `ParsedReply`, `TIMEZONE`); a forma/calendário dos instantes usa `lc._instant`
e o formato do código de recusa usa `lc._ERROR_CODE`. Nada foi copiado: um teste de AST proíbe nome de função/classe do cliente ou do parser e os
literais do fuso e do formato de código no módulo.

## Superfície (assinaturas de §10)

```text
MAX_OUTBOUND_CHARS = 3500
delivery_window_open(at: datetime) -> bool
render_applied(receipt: AppliedReceipt, parsed: ParsedReply) -> str          # T-01 / T-01b / T-02
render_applied_plain() -> str                                                # T-03
render_clarification(reason, *, detail: NoCommand | None, refusal_code: str | None, due_at: str | None) -> str   # T-10…T-18
render_not_recorded() -> str                                                 # T-19
render_summary(items: Sequence[FollowupItem], *, more_pages: bool) -> str    # T-20 / T-21
render_query_unavailable() -> str                                            # T-22
MessageError(field)        # ACRÉSCIMO: falha tipada de entrada; só o nome do campo
```

Acréscimo justificado: `MessageError` (o contrato exige "falha tipada sem payload"; o §10 não nomeia a classe). `MAX_OUTBOUND_CHARS` é a constante de §10 que a
U8 usará no limite de 3.500 caracteres da cobrança (B4.10 passo 5); aqui só é exportada e verificada (todo texto desta unidade tem menos de 700).

## Interpretações adotadas onde o contrato é omisso (revisão Nina)

Nenhuma bloqueia. Todas escolhem o lado que **recusa** (`MessageError`) em vez de gerar um texto que o banco não confirmou. Cada uma tem teste; trocar
qualquer uma é local ao módulo.

| # | Lacuna | Escolha | Teste |
|---|---|---|---|
| J1 | Qual texto: T-01, T-01b ou T-02 | Pelo parser: `date_status` OK com andamento → T-01; OK sem andamento → T-01b; qualquer outro estado → T-02. Os dados vêm do **recibo** (`current_next_contact`), nunca do parser | `test_m01_*`, `test_m02_*`, `test_t01_date_comes_from_the_receipt_*`, `test_receipt_parser_combination_matrix` |
| J2 | OK, mas o recibo não traz cobrança pendente | Falha `receipt.current_next_contact` (afirmar "Próxima cobrança" sem data do banco seria inventar) | `test_receipt_parser_combination_matrix` |
| J3 | Estado sem data **e** sem andamento | Falha `parsed.summary` (B1.10 linha 6 já fecha esse caso como `unrecognized_command`; nunca é aplicado) | `test_receipt_parser_combination_matrix` |
| J4 | `ParsedReply` incoerente (OK sem instante, instante sem OK, resumo vazio, tipo errado) | Falha `parsed` | `test_render_applied_rejects_inconsistent_parser_results` |
| J5 | Linha de janela (B2.7) em T-02 | Só em T-01/T-01b, "logo depois de Próxima cobrança"; T-02 não tem essa linha | `test_m03_*`, `test_t02_never_adds_the_window_line` |
| J6 | `{H}h{MM}` e dia | Hora sem zero à esquerda, minuto com dois dígitos (`7h30`, `9h05`, `0h00`); segundos ignorados; data `DD/MM/AAAA` e dia da semana pelo calendário de Brasília (nomes fixos em português, sem locale) | `test_t01_hour_format_*`, `test_t01_names_every_weekday_*`, `test_t01_converts_*` |
| J7 | `render_clarification` com argumento que não se aplica ao motivo (`detail` fora de `unrecognized_command`; `refusal_code`/`due_at` fora de `patch_rejected`) | Falha tipada (campo `detail`, `refusal_code` ou `due_at`): evita mascarar bug do chamador | `test_clarification_rejects_invalid_or_ambiguous_arguments` |
| J8 | `unrecognized_command` sem `detail` (consulta fechada, B3.4) | Falha `detail`: a consulta responde T-20/21/22, nunca T-12…T-14 | idem |
| J9 | `patch_rejected` | Exige `refusal_code` no formato do cliente. `invalid_date` exige `due_at` (a data que o parser resolveu; sem ela não há como completar T-17) → T-17. Qualquer outro código → T-18, e `due_at` presente com outro código falha | `test_m08_*`, `test_t17_*`, `test_t18_*` |
| J10 | `render_summary` com situação `completed`/`no_action_needed` | Falha `items`: a fila não os devolve (A2 §5) e o texto de T-20 não tem linha para eles, então a soma não fecharia | `test_summary_refuses_statuses_*` |
| J11 | Limite de 500 (B3.2: 10 páginas × 50) | `items` com mais de 500 falha; `more_pages=True` exige exatamente 500 (a frase "cobre os 500 primeiros" seria falsa de outro modo); `str`/`bytes` não são fila (um `""` viraria T-21) | `test_summary_rejects_more_than_500_items`, `test_summary_more_pages_requires_exactly_500_items`, `test_summary_never_treats_text_or_bytes_as_a_queue` |
| J12 | `delivery_window_open` com `datetime` naive, `tzinfo` sem offset, `str`, `int`, `date`, `time`, `bool`, instante que não converte (`datetime.min`/`max`) | Falha tipada `at`; nenhuma suposição de fuso. Qualquer fuso aware é convertido para Brasília; precisão de microssegundo (17:59:59.999999 aberta; 18:00:00.000000 fechada) | `test_m12_*`, `test_window_rejects_instants_that_cannot_be_converted` |
| J13 | Rótulos "iguais aos do Portal" (B3.5 cita B2S-BDD "Rótulos de situação") | O B2S-BDD **não** está nos contextos desta missão: usei os rótulos literais de T-20 (`Precisa atualização`, `Em andamento`, `Aguardando terceiro`, `Aguardando órgão`, `Bloqueado`). Conferir contra o Portal real fica para a revisão | `test_summary_prints_every_status_line_in_portal_order` |

## Requisito → cenário → teste → código

Testes em `tests/gateway/test_licencas_messages.py`; código em `gateway/licencas_messages.py`.

| # | Requisito (fonte) | Cenário | Teste | Código |
|---|---|---|---|---|
| R1 | Puro: sem E/S/ambiente/relógio/LLM/rede/log; import sem E/S; `datetime` injetado (missão; §10) | import sob audit hook; AST sem `os`/`time`/`logging`/`json`/`print`/`now()`/`environ`; sem log; sem URL, UUID ou JID no fonte | `test_importing_the_module_does_no_io`, `test_module_source_has_no_clock_*`, `test_rendering_emits_no_log_records`, `test_texts_are_literals_*` | módulo todo |
| R2 | T-01/T-01b: texto exato, data/dia/hora do recibo em Brasília (B2.7; M01, M02) | 7 dias da semana, horas e minutos, virada de dia UTC→Brasília, offset de outro fuso | `test_m01_*`, `test_m02_*`, `test_t01_*` | `render_applied`, `_local_instant`, `_day` |
| R3 | Linha de janela quando o instante cai fora de seg–sex 07:30–18:00 (B2.7; M03, M04) | sábado, domingo, 07:29/07:30, 17:59/18:00/19:00, Natal em dia útil | `test_m03_*`, `test_m04_*`, `test_window_line_on_a_business_holiday_is_absent` | `render_applied`, `delivery_window_open` |
| R4 | T-02: motivo por estado, linha de agenda, sem recibo de cobrança (B1.7, B2.7; M05, M06) | 5 estados × com/sem cobrança pendente; dia da cobrança pendente em Brasília | `test_m05_m06_*`, `test_m06_*` | `render_applied`, `_NOT_SCHEDULED_REASON` |
| R5 | T-03 (B2.7) | texto simples | `test_t03_plain_text` | `render_applied_plain` |
| R6 | Combinações recibo × parser, todas decididas (missão) | 6 estados × 2 andamentos × 2 agendas; outcome/identity não mudam o texto | `test_receipt_parser_combination_matrix`, `test_applied_text_does_not_depend_on_*`, `test_render_applied_rejects_*` | `_checked_reply`, `render_applied` |
| R7 | T-10…T-16: todos os motivos e detalhes enumerados (B2.7; M07) | cada `ClarificationReason` e `NoCommand` | `test_m07_*`, `test_unrecognized_command_has_exactly_the_three_spoken_details`, `test_every_clarification_reason_is_covered_by_the_matrix` | `_BY_REASON`, `_BY_DETAIL` |
| R8 | T-17 com a data do parser, T-18 para os demais 400 de patch (B2.1, B4.8; M08) | 7 códigos de recusa; dia local do instante; data passada vinda do parser real | `test_m08_*`, `test_t17_*`, `test_t18_*`, `test_real_parser_past_date_*` | `_patch_rejected` |
| R9 | T-19 (B2.8) | texto | `test_t19_not_recorded` | `render_not_recorded` |
| R10 | T-20/T-21: contagens, linhas só com contagem > 0, ordem fixa, "mais de 500" antes da última linha (B3.5; M09, M10) | 0, 1, 15, 499, 500, 501 itens; críticos; sem cobrança; pior caso de 500 itens | `test_m09_*`, `test_summary_*`, `test_m10_*` | `render_summary` |
| R11 | T-22 (B3.3) | texto | `test_t22_query_unavailable` | `render_query_unavailable` |
| R12 | `delivery_window_open` exatamente §10/D2/BEC §4: bordas por minuto e segundo, fins de semana, feriado útil, fuso do host irrelevante (M12) | tabela de bordas; **todos os 10.080 minutos de uma semana**; instantes aware em UTC/Tóquio/Brasília e horário de verão histórico (2018: −02:00); processo em `TZ` UTC, Tóquio, Nova York e Kiritimati (subprocesso real) | `test_m12_*`, `test_window_is_independent_of_the_process_timezone` | `delivery_window_open`, `_in_brasilia` |
| R13 | Referências aware / naive / tipo errado e instantes inconvertíveis (missão) | naive, `tzinfo` sem offset, 8 tipos errados, `datetime.min`/`max` | `test_m12_window_rejects_*`, `test_window_rejects_instants_that_cannot_be_converted` | `delivery_window_open` |
| R14 | Texto curto e limpo; Unicode/bytes/caracteres (B2.7, M11) | todo texto gerado: < 700 caracteres, ≤ `MAX_OUTBOUND_CHARS`, NFC, sem `@`/UUID/JID/código de 40 hex, sem espaço duplo/aparado/controle, bytes UTF-8 > caracteres | `test_m11_every_text_is_one_short_clean_message`, `test_texts_count_characters_not_bytes` | módulo |
| R15 | Nunca eco de texto de pessoa, código, ID, nome ou campo livre do Portal (BEC §5; B2.7) | `SENTINEL`, código, UUIDs e envelope no resumo/recibo/itens não aparecem no texto | `test_applied_output_never_echoes_*`, `test_summary_never_echoes_*` | módulo |
| R16 | Falha tipada sem payload (missão) | só o nome do campo no erro, `repr` e `args`; sem causa encadeada | `test_errors_never_carry_the_payload`, `test_render_applied_rejects_*`, `test_clarification_rejects_*`, `test_summary_rejects_*` | `MessageError`, `_reject` |
| R17 | Determinismo, sem mutação das entradas (missão) | repetição idêntica; recibo/resultado/itens intactos | `test_rendering_is_deterministic_and_does_not_mutate_inputs` | módulo |
| R18 | Integração real com o parser U5 (§10 + §12) | respostas reais de `parse_message` viram T-01, T-02, T-12, T-13, T-14, T-17 | `test_real_parser_*` | módulo |
| R19 | Contrato público (§10) e reuso sem cópia (missão) | assinaturas exatas; só as 7 funções + `MessageError`; tipos do cliente/parser importados | `test_public_surface_*`, `test_module_defines_exactly_*`, `test_module_reuses_client_*` | módulo |

## Limites explícitos

- **Só textos.** Quem fala, quando silencia, o limite de 24 h de resposta (B2.5), o recibo do A1, `replyTo`, a repetição após reinício (B2.8) e o `attempt_id`
  são do consumidor (U7/U8/U9). Nenhum texto sai daqui sem que o chamador o peça.
- **Os textos descrevem o que o banco confirmou, não o futuro.** T-01/T-02 usam o recibo (`current_next_contact`); T-17 usa a data que o parser resolveu porque
  a recusa não traz recibo. O gateway não julga se a data é futura (decisão do banco).
- **A cobrança (D4) não é renderizada aqui.** O texto da cobrança é gerado pelo banco (`PreparedIntent.text`); a U8 só confere o limite de 3.500 caracteres.
- **Janela única.** O banco é a autoridade (BEC §4); `delivery_window_open` é só o gate de segurança do gateway e a linha de aviso de T-01. Sem calendário
  de feriados (decisão C do Glauco): feriado em dia útil abre.
- **Banco de fusos.** `zoneinfo` lê `tzdata` do sistema na primeira avaliação; ausência vira `MessageError("timezone")`. O horário de verão histórico (até 2019) depende
  do `tzdata` instalado; as datas atuais não têm horário de verão.
- **Rótulos do Portal** (J13): não conferidos contra o B2S-BDD (ausente do contexto) nem contra o Portal real.
- **Nada aqui prova entrega, ciclo real ou produção.** Fixture ou teste verde não prova deploy (DELTA).

## Mutação

`/home/clawd/licencas-hermes-evidence/u6/mutate.py` troca uma regra por vez e roda os testes: 38 de 39 mutantes mortos. O sobrevivente é **equivalente**:
`erro vaza campo errado` só acrescenta o `repr` do próprio nome do campo à mensagem do erro (o nome do campo não é payload; o teste de vazamento usa o valor recebido).
Um segundo sobrevivente da primeira rodada (`str aceito como sequencia`) mostrou que `""` viraria T-21: ganhou o teste `test_summary_never_treats_text_or_bytes_as_a_queue`
e passou a morrer.

## Dívida (P2/P3, sem faxina nesta unidade)

- **P3** J1–J12 aceitas por Nina para esta unidade: recusas preservam contrato e não inventam confirmação do banco. J13 fica como dívida documental: conferir rótulos contra Portal/B2S-BDD antes da prova ponta a ponta (dona: Nina; resolução: comparação literal registrada).
- **P3** T-01/T-02 dizem "Você ficou como responsável" também quando `identity_state` é `pending`; o texto não cita número nem nome (BEC §2), então não afirma identidade, mas não distingue os dois estados.
- **P3 (herdado)** A resposta a consulta fecha a captura como `unrecognized_command` (F8); `render_clarification` por isso **recusa** esse motivo sem `detail`.
- **P3** `MAX_OUTBOUND_CHARS` só é consumida pela U8; aqui é exportada e testada, sem uso interno.

## Comandos reais

```bash
cd /home/clawd/worktrees/hermes-licencas-acompanhamento
HERMES_HOME=$(mktemp -d) /home/clawd/.local/share/hermes-agent/venv/bin/python -m pytest -o addopts= -q \
  tests/gateway/test_licencas_messages.py -p no:cacheprovider -p no:xdist
HERMES_HOME=$(mktemp -d) /home/clawd/.local/share/hermes-agent/venv/bin/python -m pytest -o addopts= -q \
  tests/gateway/test_licencas_journal.py tests/gateway/test_licencas_bridge.py tests/gateway/test_licencas_client.py \
  tests/gateway/test_licencas_connector_config.py tests/gateway/test_whatsapp_group_gating.py \
  tests/gateway/test_licencas_reply_parser.py tests/gateway/test_licencas_messages.py -p no:cacheprovider -p no:xdist
/home/clawd/.local/share/hermes-agent/venv/bin/ruff check gateway/licencas_messages.py tests/gateway/test_licencas_messages.py
/home/clawd/.local/share/hermes-agent/venv/bin/ruff format --check gateway/licencas_messages.py tests/gateway/test_licencas_messages.py
git diff --check   # e, para arquivos novos: git diff --no-index --check /dev/null <arquivo>
/home/clawd/licencas-hermes-evidence/u6/sweep9.sh      # sweep dos 9 vetores
/home/clawd/.local/share/hermes-agent/venv/bin/python /home/clawd/licencas-hermes-evidence/u6/mutate.py
```

Resultados desta rodada: RED (módulo ausente: `ModuleNotFoundError: gateway.licencas_messages`) → GREEN focal **194 passed**; regressão (journal, bridge, client, config, gating,
parser + messages) **1715 passed** (1521 anteriores + 194); ruff `check` e `format --check` limpos. Evidências: `/home/clawd/licencas-hermes-evidence/u6/`
(`RED.log`, `GREEN-focal.log`, `regression.log`, `mutation.log`, `ruff.log`, `diffcheck.log`, `sweep-*.log`, `ULTIMO-COMANDO.txt`).

## Fechamento Nina

Reexecução independente como `clawd`, venv real e `HERMES_HOME` temporário: **1715 passed in 38.97s**; ruff check e format aprovados. Nina confrontou textos com T-01–T-22, fronteiras da janela e resumo. Sweep dos nove vetores sem achados novos.

Auditor canônico realmente invocado no worktree: `/codex:review --wait --scope working-tree`, via Claude Code; **falhou**, sem veredito: `workspace routing discovery failed` e `Reviewer failed to output a response`. Não é Codex PASS. Fallback independente read-only em contexto fresco confrontou três arquivos e contratos: **sem P0/P1**, sem executar testes próprios. Nina aceita U6 com as limitações/dívidas acima. Nada disso autoriza produção ou demonstra entrega real; U7–U10 e gates de ativação continuam pendentes.
