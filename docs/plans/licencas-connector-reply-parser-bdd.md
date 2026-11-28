# Licenças — isolamento do conector: U5 (parser determinístico de respostas)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 REQ-R2 -->

Fonte: `DELTA-ISOLAMENTO-2026-11-28.md` (U5 separada de U6 textos), `A2-CONSUMER-COMPLEMENTO.md` §3 (B1.1–B1.12), §5 (B3.1),
§8 (B6.1), §10 (`licencas_reply_parser`) e §12.1 (P01–P43), `B-EXECUTION-CONTRACTS.md` §3 (`p_reply`, `next_contact`),
`RPC-COMPLEMENTO-CONTRATUAL.md` §1.4/§1.5 e os tipos de `gateway/licencas_client.py`. Baseline: `17fd4b71b` (U4). Esta
unidade entrega **somente** o parser: não implementa textos (U6), entrada (U7), cobrança (U8), ciclo (U9) nem serviço (U10); não cria
consumidor, não ativa nada, não toca produção, rede, credencial, cron nem mensagem.

**Decisão do owner lida (28/11/2026), G5:** isolamento do grupo com administrativo mantido; root/agente administrativo pode
ler. Sem isolamento universal e sem autorização de credenciais. Este módulo não tem segredo nem E/S, então a decisão não o altera.
Produção continua bloqueada pelos gates backend B2, principals/policies, A1/manifesto, revisão, prova ponta a ponta e janela D2 de sábado sem envio.

## Arquivos (exatamente três, todos novos)

| Arquivo | Papel |
|---|---|
| `gateway/licencas_reply_parser.py` | `parse_message`, `extract_codes`, `has_cued_date`, `fit_text`, enums, `ParsedReply/Query/Nothing`, `ReplyParserError` |
| `tests/gateway/test_licencas_reply_parser.py` | 260 testes (112 funções) contra calendário e `zoneinfo` reais; sem dublê no lugar do parsing |
| `docs/plans/licencas-connector-reply-parser-bdd.md` | Este documento |

Nenhum arquivo existente foi alterado. Validação reusa o cliente: `lc._instant` (forma e calendário do `message_timestamp`) e
`lc._PROMPT_TOKEN` (o código de 40 hexadecimais); nenhuma regra foi copiada (um teste de AST proíbe nome de função/classe do cliente
e o literal `[0-9a-f]{40}` no parser).

## Superfície (assinaturas de §10, sem acréscimos de função)

```text
TIMEZONE = "America/Sao_Paulo"  MAX_SUMMARY_CHARS = 2000  TEXT_JSON_BUDGET_BYTES = 12_000
ROLLOVER_MAX_DAYS = 183         DEFAULT_CONTACT_TIME = (7, 30)
DateStatus{OK,NONE,DECLARED_NONE,UNRECOGNIZED,INVALID,MULTIPLE}  NoCommand{EMPTY,TEXT_TOO_LONG,MULTIPLE_CODES}  QueryKind{SUMMARY}
ParsedReply(summary, due_at, date_status, code)   ParsedQuery(kind)   ParsedNothing(detail, has_code)    # frozen, slots
extract_codes(text) -> tuple[str, ...]
parse_message(text, *, has_quote, message_timestamp) -> ParsedReply | ParsedQuery | ParsedNothing | None
has_cued_date(text, *, message_timestamp) -> bool
fit_text(text) -> tuple[str, bool]
ReplyParserError(field)        # ACRÉSCIMO: falha tipada de entrada; só o nome do campo
```

Acréscimos justificados: `ReplyParserError` (o contrato exige "falha tipada sem payload"; o §10 não nomeia a classe) e `repr=False` em
`ParsedReply.summary` e `.code` (texto de pessoa e token não vão para log/`repr`; igualdade continua comparando tudo).

## Interpretações adotadas onde o contrato é omisso (revisão Nina)

Nenhuma bloqueia: o contrato fixa o comportamento nos exemplos P01–P43 e todas escolhem o lado que **recusa** em vez de adivinhar. Estão
cada uma com teste; se Nina discordar, é troca de uma regex ou constante.

| # | Lacuna | Escolha | Teste |
|---|---|---|---|
| I1 | Onde começa `PREF` na forma F quando palavras do vocabulário também precedem o gatilho (`Pedido de retorno em 15/12`) | `PREF` = a **maior** corrida de palavras do vocabulário (até 6) imediatamente antes da data; o que sobra à esquerda é o andamento | `test_trigger_prefix_is_the_longest_*`, `test_prefix_of_more_than_six_*` |
| I2 | Marcador de lista (B1.3) | `-`, `*`, `•` ou **um** dígito + `)`/`.`, sempre seguido de espaço (`10)` e `-15/12` não são marcador) | `test_list_marker_needs_one_digit_*` |
| I3 | Detecção de data depois de remover o código | O código sai **antes** de procurar data (`15/12 <código>` é linha só de data), coerente com B1.8 passo 1 antes do passo 2 | `test_code_removal_happens_before_date_detection` |
| I4 | `has_cued_date` com data inexistente (`cobrar 31/02`) | Só conta data que **existe** no calendário (por isso a função recebe `message_timestamp`) | `test_p41_cued_date` |
| I5 | Uma data resolvida + outra inexistente/não entendida | `OK` (a tabela B1.7 diz "exatamente uma data resolvida"); a linha ruim fica no andamento | `test_one_resolved_date_with_other_noise_*` |
| I6 | Separador em `DATA_EXT` (`15 de dez/2026`) | Cada posição aceita qualquer das três formas (a regra "mesmo separador" é só de `DATA_NUM`) | `test_p10_*`, `test_written_month_*` |
| I7 | Hora local inexistente (lacuna de horário de verão histórico) / ambígua | Inexistente → `INVALID`; ambígua → primeira ocorrência (`fold=0`, offset do `zoneinfo`) | `test_wall_time_in_the_dst_gap_*`, `test_ambiguous_wall_time_*` |
| I8 | "colapsar espaços" na consulta (B3.1) | Qualquer espaço Unicode, inclusive `\n`, vira um espaço; `resumo ?` (espaço antes do `?`) **não** é comando | `test_p37_only_exact_commands_are_queries` |
| I9 | Rótulo de código (B1.8 passo 1) | `codigo` ou `cod.`, com `:` opcional, só quando a linha **perdeu** um código | `test_code_label_*` |
| I10 | `UNRECOGNIZED` por "começa com `PREF` com gatilho e continua" | Exige resto não vazio e que a linha não seja `PREF DATA`; `cobrar` sozinho é `NONE` | `test_unrecognized_needs_the_exact_expression_*` |
| I11 | Limites de ano | Ano de 4 dígitos só `20xx`; 2 dígitos = `2000+AA`; `message_timestamp` fora de 0001–9999 depois da conversão local falha tipado | `test_explicit_year_*`, `test_timestamp_year_edges_*` |

## Requisito → cenário → teste → código

Testes em `tests/gateway/test_licencas_reply_parser.py`; código em `gateway/licencas_reply_parser.py`.

| # | Requisito (fonte) | Cenário | Teste | Código |
|---|---|---|---|---|
| R1 | Pura, sem E/S/ambiente/relógio/LLM/rede; import sem E/S (missão; B1.5) | import sob audit hook sem `open`/socket/exec; AST sem `os`/`time`/`logging`/`print`/`environ`; sem log | `test_importing_the_module_does_no_io_*`, `test_module_source_has_no_clock_*`, `test_parser_emits_no_log_records` | módulo todo |
| R2 | Agora = `message_timestamp`, nunca o relógio nem o fuso do processo (B1.5, P39) | relógio envenenado; `TZ` UTC/Tóquio/NY/Kiritimati; mesma saída | `test_p39_*`, `test_parse_is_repeatable_*` | `_reference` |
| R3 | Data só ancorada (L/F), nunca "a única data do texto" (B1.3; P04–P06, P25, P26) | datas dentro do andamento, valores `R$ 15.12`, palavra fora do vocabulário | `test_p04_*`, `test_p05_*`, `test_p25_*`, `test_p26_*` | `_DATE_LINE`, `_DATE_TAIL`, `_scan_line` |
| R4 | Gramática `DATA`/`HORA`, marcador, pontuação, caixa/acentos (B1.1, B1.4; P07–P10, P24, P27) | formas numéricas, ISO, por extenso, 14 meses, horas válidas/inválidas | `test_p07_*`…`test_p10_*`, `test_p24_*`, `test_p27_*`, `test_written_month_*` | `_DATE`, `_TIME`, `_fold`, `_core` |
| R5 | Resolução, ano, rollover de 183 dias, calendário real (B1.5; P11–P19, P43) | 05/01, 20/11, 27/11; `dia N` entre meses/anos; semana; bissexto; 183 d exatos e +1 min; instante igual ao da mensagem | `test_p11_*`…`test_p19_*`, `test_year_rollover_limit_*`, `test_leap_day_*`, `test_same_instant_*`, `test_message_instant_is_converted_*` | `_rolled`, `_next_day_of_month`, `_relative_day`, `_resolve` |
| R6 | Offset e saída do `zoneinfo` (B1.5; P43) | verão histórico 2018/2019, lacuna, hora ambígua, virada de ano | `test_p43_*`, `test_wall_time_in_the_dst_gap_*`, `test_ambiguous_wall_time_*` | `_moment` |
| R7 | Estados da data e precedência (B1.6, B1.7; P20–P23) | `MULTIPLE` > `INVALID` > `DECLARED_NONE` > `UNRECOGNIZED` > `NONE`; mesma data duas vezes é `OK` | `test_p20_*`…`test_p23_*`, `test_state_precedence_*` | `_date_status` |
| R8 | Andamento (B1.8; P01–P03, P28–P29) | recorte do gatilho com acentos que mudam de tamanho na decomposição, separadores finais, espaços/tabs, linhas vazias, ≥3 alfanuméricos | `test_p01_*`…`test_p03_*`, `test_summary_*`, `test_trigger_cut_*` | `_summary` |
| R9 | Código: 40 hex minúsculos, máximo, distintos (B1.2; P28–P34) | `x`+código, 39/41, maiúsculas, vizinhos de pontuação, duplicado, dois distintos | `test_p28_*`…`test_p34_*`, `test_code_*` | `extract_codes`, `_lines_without_codes` |
| R10 | Ordem de decisão e `None` (B1.10 linhas 2–7; P33–P35, P40) | EMPTY/TEXT_TOO_LONG/MULTIPLE_CODES, precedência entre eles, 2000/2001 em pontos de código | `test_decision_table_rows`, `test_multiple_codes_beat_*`, `test_p35_*`, `test_p40_*` | `parse_message` |
| R11 | Consulta `resumo` por igualdade (B3.1; P36, P37) | `/Resumo dos Alvarás?!.` sim; `me manda o resumo`, `//resumo`, com citação, com código não | `test_p36_*`, `test_p37_*` | `_is_query` |
| R12 | `has_cued_date` (B2.1; P41) | gatilho + data existente; só data; data no meio | `test_p41_cued_date` | `has_cued_date` |
| R13 | `fit_text`: 12.000 bytes de JSON UTF-8, ponto de código (B6.1; P42) | ASCII 8192; 3001 emojis → 2999; escapes JSON; nunca parte ponto de código; substituto solto falha tipado | `test_p42_*`, `test_fit_text_*`, `test_p38_property_fit_text_*` | `fit_text`, `_json_bytes` |
| R14 | Nunca emitir patch inválido (B1.12, P38) | 1500 textos gerados (semente fixa): `due_at` casa o instante do cliente e o offset do `zoneinfo`; código casa o token; limites; invariantes | `test_p38_property_*`, `test_parsed_values_are_accepted_by_the_real_client_payload_validators`, `test_only_the_contract_patch_keys_*` | `_resolve`, `_summary` |
| R15 | Falha tipada sem payload; sem log (missão) | texto/`has_quote`/instante inválidos; nenhum valor no erro, `repr` ou log | `test_invalid_input_raises_*`, `test_errors_never_carry_the_payload`, `test_has_cued_date_and_parse_validate_*`, `test_repr_of_results_*` | `ReplyParserError`, `_invalid`, `_check_text` |
| R16 | Contrato público (§10) | constantes, enums, dataclasses `frozen/slots`, campos | `test_constants_and_enums_*`, `test_results_are_frozen_*`, `test_module_defines_exactly_*` | módulo |
| R17 | Reuso, sem cópia (missão) | importa `lc._instant`, `lc._PROMPT_TOKEN`; sem nome de função/classe do cliente | `test_module_reuses_client_validations_*` | módulo |
| R18 | Robustez | linhas hostis de 12–25 mil caracteres em tempo linear; Unicode (largura total, NBSP, `İ`, `ß`) | `test_long_hostile_lines_stay_linear`, `test_unicode_*`, `test_fullwidth_*` | `_fold` |

## Limites explícitos

- **Parser, não decisão de negócio.** Devolve o que entendeu; quem fala, silencia, aplica ou fecha com `missing_correlation`/`text_truncated`
  (linhas 1 e 3 de B1.10) é o chamador (U7). O parser nunca chega a `text_truncated`.
- **P38 só prova o lado do parser.** "A citação repassada casa `{8,128}`" (B1.12) é do consumidor (U7): o parser recebe `has_quote: bool`, não o ID.
  O teste cobre `due_at`, código, limites e a aceitação pelos validadores reais do cliente.
- **`fit_text` e `parse_message` são independentes.** Quem recebe `text_truncated` verdadeiro (do A1 ou de `fit_text`) não chama `parse_message`; o parser não limita o tamanho
  da entrada (a regex é linear; `test_long_hostile_lines_stay_linear`, ~25 mil caracteres), a garantia de 12.000 bytes é de `fit_text` no chamador.
- **Banco de fusos.** `zoneinfo` lê `tzdata` do sistema na primeira data resolvida; ausência vira `ReplyParserError("timezone")`. Um `tzdata` do sistema com regras diferentes do banco
  mudaria offsets de datas históricas (2018/2019); datas atuais (sem horário de verão desde 2019) são estáveis.
- **O parser não julga se a data é futura.** Data passada continua `OK` e o banco recusa (`invalid_date`; B1.7). O relógio do banco não é testado aqui.
- **Texto livre fora do contrato** (`15 12`, `quinta que vem`, `dia quinze`, `semana que vem`) não é data: vira `NONE` ou `UNRECOGNIZED`, nunca interpretação.
- **Nada aqui prova entrega, ciclo real ou produção.** Fixture ou teste verde não prova deploy (DELTA).

## Mutação

`/home/clawd/licencas-hermes-evidence/u5/mutate.py` troca uma regra por vez e roda os testes: 23 de 25 mutantes mortos; 2 sobreviveram e são **equivalentes**:

- `posterior >= em vez de >`: com o instante da data igual ao da mensagem, o ano seguinte fica sempre a 365/366 dias (> 183), então o resultado é o mesmo ano nos dois casos.
- `compara parede e instante`: a mutação ficou ligada por `and` ao teste original, logo não altera nada.

Um terceiro (`maiusculas em codigo`) sobreviveu na primeira rodada e fez o teste P32 ficar mais forte (agora exige que a sequência permaneça no andamento); rodada seguinte o mata.

## Dívida (P2/P3, sem faxina nesta unidade)

- **P3** Regex `_DATE_TAIL` varre início de texto sem limite de entrada; linear, mas sem teto próprio (o teto é de `fit_text` no chamador).
- **P3** Rótulo de código aceita só `codigo`/`cod.` com `:` opcional (acento é ignorado: `Código:` e `cód.` valem); `codigo.` ou `ref:` ficam no andamento.
- **P3** I1–I11 acima aguardam confirmação de Nina; trocar qualquer uma é local ao módulo.
- **P3 (herdado)** Resposta a consulta fecha captura como `unrecognized_command` (F8) e T-textos ficam para U6.

## Comandos reais

```bash
cd /home/clawd/worktrees/hermes-licencas-acompanhamento
HERMES_HOME=$(mktemp -d) /home/clawd/.local/share/hermes-agent/venv/bin/python -m pytest -o addopts= -q \
  tests/gateway/test_licencas_reply_parser.py -p no:cacheprovider -p no:xdist
HERMES_HOME=$(mktemp -d) /home/clawd/.local/share/hermes-agent/venv/bin/python -m pytest -o addopts= -q \
  tests/gateway/test_licencas_journal.py tests/gateway/test_licencas_bridge.py tests/gateway/test_licencas_client.py \
  tests/gateway/test_licencas_connector_config.py tests/gateway/test_whatsapp_group_gating.py \
  tests/gateway/test_licencas_reply_parser.py -p no:cacheprovider -p no:xdist
/home/clawd/.local/share/hermes-agent/venv/bin/ruff check gateway/licencas_reply_parser.py tests/gateway/test_licencas_reply_parser.py
/home/clawd/.local/share/hermes-agent/venv/bin/ruff format --check gateway/licencas_reply_parser.py tests/gateway/test_licencas_reply_parser.py
git diff --check   # e, para arquivos novos: git diff --no-index --check /dev/null <arquivo>
/home/clawd/licencas-hermes-evidence/u5/sweep9.sh      # sweep dos 9 vetores
/home/clawd/.local/share/hermes-agent/venv/bin/python /home/clawd/licencas-hermes-evidence/u5/mutate.py
```

Resultados desta rodada: RED (módulo ausente) → GREEN focal **260 passed**; regressão (journal, bridge, client, config, gating + parser) **1521 passed**
(1261 anteriores + 260); ruff `check` e `format --check` limpos. Evidências: `/home/clawd/licencas-hermes-evidence/u5/`
(`RED.log`, `GREEN-focal.log`, `regression.log`, `mutation.log`, `ruff.log`, `diffcheck.log`, `sweep-*.log`, `ULTIMO-COMANDO.txt`). Sem commit nem push.
