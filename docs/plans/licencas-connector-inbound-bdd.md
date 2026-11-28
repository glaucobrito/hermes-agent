# Licenças — isolamento do conector: U7 (entrada do grupo)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 REQ-R2 -->

Fonte: `RETOMADA-CONSUMIDOR-2026-11-28-U7.txt`, `DELTA-ISOLAMENTO-2026-11-28.md` (U7 entrada separada de U8 cobrança e U9 ciclo; a decomposição do DELTA prevalece
sobre o A2c-3 do complemento), `A2-CONSUMER-COMPLEMENTO.md` (B1.10/B1.12, B2.1–B2.8, B3.1–B3.5, B4.1, B4.4–B4.9, B4.11, B6.1–B6.2, §10 e §12 casos E01–E54),
`B-EXECUTION-CONTRACTS.md` §3/§5, `RPC-COMPLEMENTO-CONTRATUAL.md` §1.4–§1.5, `DECISOES-GLAUCO-2026-11-27.md` (D0–D4) e os tipos reais de
`licencas_client`, `licencas_connector_config`, `licencas_bridge`, `licencas_journal`, `licencas_reply_parser` e `licencas_messages`.
Baseline: `647eb3864` (U6), 1715 testes verdes. Esta unidade entrega **somente** a entrada: `Settlement` e `LicencasInbound`. Não há cobrança (U8), ciclo/saúde (U9),
serviço (U10), HTTP/CLI/listener, LLM, modelo, sessão, memória, ferramentas, cron, credencial, produção nem mensagem real.

**Decisão do owner lida (28/11/2026), G5:** isolamento do grupo com administrativo mantido; root/agente administrativo pode ler. Confirmado na leitura: este módulo não tem
segredo, não lê ambiente, arquivo nem perfil; recebe cliente, bridge e diário já construídos. Não se alega isolamento universal. Credenciais e produção seguem não autorizadas;
backend B2, principals/policies, A1/manifesto, janela e prova ponta a ponta continuam gates. J1–J12 (U6) aceitos como falha tipada; J13 (rótulos) pendente da prova do Portal;
P3 de copy/owner-identity herdado.

## Arquivos (exatamente três, todos novos)

| Arquivo | Papel |
|---|---|
| `gateway/licencas_inbound.py` | `Settlement`, `LicencasInbound.process_lease`, `LicencasInbound.resume_captured`, `CORRELATION_INVALID_CLOSES` |
| `tests/gateway/test_licencas_inbound.py` | Pipeline com `LicencasClient` real sobre `httpx.MockTransport`, `DurableBridge` real contra o servidor HTTP loopback sintético da U3, `LicencasJournal` real em `tmp_path`, parser e textos reais; relógio injetado |
| `docs/plans/licencas-connector-inbound-bdd.md` | Este documento |

Nenhum arquivo existente é alterado. Tudo que existe é reutilizado (`lc._OWNER_JID`, `lc._RECEIPT_MESSAGE_ID`, `lc._MEDIA_TYPE`, `lb.account_binding_hash`, `A1Envelope.integrity_ok`,
`DurableBridge.membership`, `rp.parse_message/extract_codes/has_cued_date/fit_text`, `msg.render_*`); um teste de AST proíbe redefinir validadores, hashes, parser ou textos aqui.

## Superfície (§10)

```text
class Settlement(enum.Enum): SETTLED; TRANSIENT; CLOSE_INTEGRATION
class LicencasInbound:
    __init__(*, client: LicencasClient, config: LicencasClientConfig, bridge: DurableBridge,
             journal: LicencasJournal, clock: Callable[[], datetime], sleep=asyncio.sleep)
    async process_lease(lease: A1Lease) -> Settlement
    async resume_captured(*, skip: frozenset[str], stop: asyncio.Event) -> int
CORRELATION_INVALID_CLOSES = True      # B1.12: P38 verde do lado do parser + citação {8,128} do lado daqui
```

**Divergência da assinatura de §10 (justificada).** `sleep` é um acréscimo só de teclado nomeado, com padrão `asyncio.sleep`: B4.7 manda repetir `503 busy` em 0,5/1/2 s e o teste
precisa provar a sequência sem dormir. Não há outro relógio global: `clock` é injetado e devolve `datetime` consciente de fuso.
**Tipo de configuração.** §10 nomeia `LicencasClientConfig`; é o tipo canônico realmente existente da fatia que esta unidade usa (`group_jid`, `instance_id`, `account_binding_hash`).
O `ConnectorConfig` (U2) agrega bridge/estado e é problema da U9/U10; usá-lo aqui daria autoridade de diretório/URL que a entrada não precisa. Sem divergência de tipo.
`resume_captured` devolve o número de capturas **encerradas** (com a decisão registrada e a resposta, se devida, encerrada) nesta passada.

## Interpretações adotadas onde o contrato é omisso (revisão Nina)

Nina aceita I1–I12 para esta unidade, com limites abaixo; não são prova de ativação. Atestação por JID de número continua dependente da prova G2 da bridge real, sem inferir identidade de LID. A revisão canônica foi tentada e falhou por infraestrutura; o parecer independente é fallback, não Codex PASS.

| # | Lacuna | Escolha |
|---|---|---|
| I1 | Quem faz a consulta de participação (B4.5 "uma por passada, reutilizada ≤10 s") | `bridge.membership(ator)` por **mensagem**, repetida antes de cada RPC de ator se o último atestado tem mais de 10 s no relógio **injetado** (inclusive relógio que andou para trás). Cada RPC de ator vai com atestado ≤10 s |
| I2 | Ack devolvido `False` (lease vencido, 404, 500) | `TRANSIENT`: nada foi perdido; o envelope volta e a repetição é idempotente (E54) |
| I3 | `Settlement` em falha de defeito (400 de forma, `RequestError`, `capture_integrity`, resposta incoerente) | `TRANSIENT` sem ack, `envelope_id` na memória do processo e **nenhuma nova chamada** à fachada para ele até reiniciar (E15); alerta só com evento/código |
| I4 | `MessageError` de `render_summary` (item fora da fila, 500 itens sem `more_pages`) | Falha da consulta (B3.3): sem resposta e sem ack; na 3ª entrega T-22. Não vira sucesso |
| I5 | `MessageError` em `render_applied` (recibo sem a agenda que o parser pediu) | O banco **aplicou**; responde T-03 (B2.8 "recibo não pôde ser relido") com evento `render_fallback`; nunca afirma data que o banco não devolveu |
| I6 | Resposta com `ReplyParserError` (texto não codificável) | Defeito (I3) |
| I7 | Falha de consulta durante a retomada (sem `delivery_count`) | Sem resposta; o item fica `captured` e é tentado na passada seguinte. T-22 só existe na entrega pelo A1 |
| I8 | `push_name` | `\t \n \r` e **qualquer** caractere de controle (`Cc`) viram espaço, aparado; vazio → `None`. Superconjunto do B4.6: o cliente recusa `Cc` e a mensagem inteira ficaria presa no A1 |
| I9 | `CLOSE_INTEGRATION` na retomada (envio recusado `chat_not_configured`) | O item não conta como encerrado e fica pendente; a falha de escopo é reportada pela U9 (saúde), não por este retorno |
| I10 | Telefone atestado | Só JID de número (`^[1-9][0-9]{7,14}(:[0-9]{1,5})?@s\.whatsapp\.net$`) **presente** na lista conclusiva, sem o sufixo `:N`; `@lid` nunca (B4.5, risco 14.10 do complemento: a revisão canônica deve confirmar) |
| I11 | Anexo/legenda | Sem `replyTo` quando `content_type != "text"` (B2.4); na retomada o tipo é desconhecido e se tenta citar, caindo para sem citação no 422 |
| I12 | `provider_timestamp` impossível de converter | Tombstone `envelope_malformed` (nada capturável) |

## Requisito → cenário → teste → código

Testes em `tests/gateway/test_licencas_inbound.py`; código em `gateway/licencas_inbound.py`. IDs `Exx` = §12.4 do complemento.

| # | Requisito (fonte) | Cenário | Teste | Código |
|---|---|---|---|---|
| R1 | Superfície, sem E/S no import, sem relógio global, sem modelo/sessão/ferramenta/rede própria (§10; missão) | assinatura; AST sem `os`/`socket`/`subprocess`/`time.time`/`datetime.now`/`print`/cobrança; processo isolado importa sem carregar `run_agent`, `model_tools`, `gateway.run`, adapters, `tools` | `test_r1_*` | módulo |
| R2 | Sem cópia (missão) | AST: nenhuma função/classe/regex do cliente, bridge, parser ou textos redefinida | `test_r2_*` | módulo |
| R3 | E0–E4: tombstone durável **antes** do ack, sem domínio (B4.4, B7.2) | envelope fora do esquema; id não bate; ator não numérico; `message_id` curto; `provider_timestamp` impossível; tombstone já existente (E22, E23, E49) | `test_e0_*`, `test_e22_*`, `test_e23_*`, `test_e49_*`, `test_mapping_impossible_provider_timestamp_*` (o gancho de ack prova que o tombstone já está em disco: `test_e0_*`, `test_e25_*`, `test_e28_*`) | `_lease`, `_tombstone` |
| R4 | E2: escopo divergente fecha a integração sem ack, sem tombstone, sem domínio (E21; DELTA) | outro grupo; outra conta; hash de conta divergente; vetor do Node | `test_e21_*`, `test_js_hash_vectors_match_node` (vetores do Node real, `u7/node-vectors.txt`) | `_check_scope` |
| R5 | E5/I1: membership ≠ inconclusivo; domínio; `:device`; sem inventar `@lid` (B4.5; E06, E07, E24–E26) | lista vazia/500/`isGroup` falso; ausente conclusivo; `@lid` com lista só de número; `:7` do dispositivo; refresh >10 s por RPC | `test_e24_*`, `test_e25_*`, `test_e26_*`, `test_e06_*`, `test_e07_*`, `test_membership_refresh_*` | `_actor` |
| R6 | B4.6: mapeamento fiel e hash do envelope estável (E01, E10, E33, E34) | nome, timestamp, citação `{8,128}`, anexo, `fit_text`, mesmo envelope em duas entregas | `test_mapping_*`, `test_e10_*`, `test_e33_*`, `test_e34_*`, `test_envelope_payload_is_stable_*` | `_message_from_envelope` |
| R7 | B4.7 `ingest_envelope`: tabela por erro (E27–E29) | busy ×3 com 0,5/1/2 s; replay 1×; 429/rede/401/403/404/503/timeout/resposta ruim → transitório; 400 → defeito; 409 → tombstone `ingest_conflict`; 413 e corpo local grande → `payload_too_large` | `test_e27_*`, `test_e28_*`, `test_e29_*`, `test_e30_*` | `_rpc`, `_ingest` |
| R8 | Ingest antes de `record_reply`; decisão B1.10; contexto só de config/transporte (E01–E05, E11–E20) | positivos T-01/T-01b/T-02; token/citação; silêncio por regra B2.1; T-10…T-15 | `test_e01_*`…`test_e20_*` | `_interpret`, `_apply`, `_clarify` |
| R9 | B4.8: matriz do `apply` (E13–E17, E31) | `invalid_correlation` com/sem fechamento; `correlation_stale`/`cycle_conflict`; `patch_rejected` (T-17/T-18); `invalid_input`; formas inválidas; auth/transitórios; conflitos relêem o estado; timeout | `test_apply_matrix_*`, `test_e15_*`, `test_e31_*` | `_refused` |
| R10 | B2.5–B2.8, B4.9: recibo antes de montar/enviar; `lic-r1-<envelope>`; ≤1; >24 h silencia; 422 sem citação mesmo `attempt_id` (E32, E35, E42–E44) | `confirmed`/`unknown` não reenviam; `in_progress` espera; 404 envia; resultados do `/send` da tabela; 24 h exatas vs +1 s | `test_e32_*`, `test_reply_age_*` (E35), `test_e42_e43_*`, `test_e44_*`, `test_send_matrix_*`, `test_receipt_route_failure_*` | `_open`, `_send` |
| R11 | B3.1–B3.5: consulta (E08, E09, E36) | igualdade do parser; páginas até 10×50; cursor `invalid_cursor` recomeça 1×; falha → sem ack até a 3ª entrega → T-22 + fechamento; consulta já respondida | `test_e08_*`, `test_e09_*`, `test_e36_*`, `test_query_*` | `_query`, `_collect` |
| R12 | B2.8, B4.11: replay terminal e reinício (E40–E48, E54) | `captured` após falha; `applied` → `already_applied` → T-01; `needs_clarification` (3 ramos); `command_key_reused` → T-03; ack perdido | `test_e40_*`…`test_e48_*`, `test_e54_*` | `_by_state` |
| R13 | B4.1: ack é o último passo e só com captura terminal + resposta encerrada (E01, E54) | ordem medida entre bridge e fachada; ack falso; falha em qualquer etapa → sem ack | `test_ack_is_the_last_step_*`, `test_no_ack_when_*`, `test_e54_*` | `_pipeline` |
| R14 | B4.2 etapa 4, §RCC 1.5: retomada (E50–E53) | cursor `None` a cada passada e nunca guardado; falha de item não interrompe; skip; ator que saiu → zero RPC além do `listCaptured`; sem nome; sem ack; stop; `invalid_cursor` 1× | `test_e50_*`…`test_e53_*`, `test_resume_*` | `resume_captured` |
| R15 | B4.13 item 11, E38: nenhum log com texto, JID, telefone, ID de mensagem, token, tentativa ou `repr` de DTO | cenários felizes e de falha com sentinelas | `test_e38_*` | `_note` |
| R16 | Fronteira de erros (missão): `MessageError`, `BridgeError`, `LicencasError`, `JournalError`; cancelamento não engolido | cada erro vira `Settlement` sem sucesso falso; `CancelledError` sobe pelo HTTP, pelo `sleep` e pelo `/send` | `test_boundary_*`, `test_cancellation_*` | `_contain` |
| R17 | E37: caminhos proibidos | só as seis rotas do A1 e as quatro operações da fachada; nunca `/messages`, `/send` sem tentativa, `/send-media`, `/edit`; nenhuma chamada de cobrança | teardown da fixture `world` (`assert_only_allowed_traffic`, roda em **todo** teste) + `test_r1_module_has_no_ambient_*` | módulo |

## Limites explícitos

- **Entrada, não ciclo.** Quem chama `process_lease`/`resume_captured`, recua (`BACK_OFF`, 5–300 s), faz saúde, escolhe a ordem da passada, para a tarefa e fecha clientes é a U9. Aqui só há as repetições internas de B4.7 (busy 0,5/1/2 s; replay 1×).
- **Fixture não prova produção.** Bridge e fachada são sintéticos; nenhum teste prova ativação, ciclo real, membership de LID no grupo real (G2), `account_binding_hash` do operador (F3) nem o formato de `instance_id` (F1).
- **Reenvio de resposta perdida:** `delivery_unknown` do A1 nunca é reenviado (risco 14.7, P3); o Portal é a fonte da verdade.
- **Poison pill residual (P2).** Defeito de forma que o consumidor não consegue transformar (ex.: `LicencasRequestError` de campo) fica sem ack até o A1 expirar a retenção; só alerta e memória do processo. O bruto continua no spool do A1.
- **Retomada sem T-22.** I7.
- **Telefone atestado por JID de número** é sensível (I10): a alternativa conservadora é nunca atestar (toda identidade pendente).
- **Cobrança, `morning_prompt`, saúde `closed`, linha de log por transição** são de U8/U9.

## Dívida (P2/P3, sem faxina nesta unidade)

- **P2 — B2.5, resposta tardia na borda de 24h.** `_open` verifica idade antes de `_summary` (consulta) ou `_apply` repetido (replay); `_send` não reavalia depois dessas esperas. Experimento efêmero do fallback independente com relógio injetado e DTOs reais mostrou envio aos 86.401s, com um ack, nos dois ramos; aplicação nova não enviou no cenário equivalente. Não demonstrou perda de registro, destinatário errado nem multiplicação de tentativas. Dona: Nina. Critério de resolução: teste que cruza 24h durante a RPC, preserva registro/ack e impede resposta tardia; definir também o fallback 422. Pela política P0/P1-only, débito registrado sem abrir rodada de correção ou re-review nesta unidade.
- **P2** Módulo único com 900 linhas já formatadas (`ruff format`): coeso (uma máquina de estados de entrada: decisão → fachada → resposta → ack), mas grande. Não foi dividido; dividir em outro arquivo só com Nina (A2c-3 do complemento previa ~450 linhas sem a formatação do repositório).
- **P3** `CORRELATION_INVALID_CLOSES` é constante de módulo trocável só em teste; o gate P1/R5 (paridade Edge/SQL) continua do executor do banco.
- **P3** Memória de defeitos cresce até reiniciar (um `envelope_id` por defeito).
- **P3 (herdado)** Resposta a consulta fecha a captura como `unrecognized_command` (F8).

## Comandos reais

```bash
cd /home/clawd/worktrees/hermes-licencas-acompanhamento
export HERMES_HOME=$(mktemp -d)
V=/home/clawd/.local/share/hermes-agent/venv/bin
$V/python -m pytest -o addopts= -q -p no:xdist -p no:cacheprovider tests/gateway/test_licencas_inbound.py
$V/python -m pytest -o addopts= -q -p no:xdist -p no:cacheprovider tests/gateway/test_licencas_{inbound,messages,reply_parser,journal,bridge,client,connector_config}.py tests/gateway/test_whatsapp_group_gating.py
$V/ruff check gateway/licencas_inbound.py tests/gateway/test_licencas_inbound.py
$V/ruff format --check gateway/licencas_inbound.py tests/gateway/test_licencas_inbound.py
git diff --check
/home/clawd/licencas-hermes-evidence/u7/sweep9.sh
```



## Resultados desta rodada

- RED: módulo ausente (`ModuleNotFoundError: gateway.licencas_inbound`) → GREEN focal **152 passed**; regressão (inbound, messages, reply_parser, journal, bridge, client, connector_config, gating) **1867 passed** (1715 + 152).
- `ruff check` e `ruff format --check` limpos; `git diff --check` limpo (arquivos novos: `git diff --no-index --check`, sem avisos).
- Mutação (`u7/mutate.py`): **24 de 24** mutantes mortos (ack antes do tombstone, sem 24 h, atestado sem renovação, sem recibo, `in_progress` reenvia, indisponível vira ausente, telefone para `@lid`, ack sem `acked`, escopo, memória de defeito, 422, busy/replay sem limite, desistência da consulta, cursor, 11ª página, reaplicar em `needs_clarification`, truncado aplica, citação curta, controle no nome, `invalid_correlation`, `replyTo` sempre, ack na retomada).
- Sweep dos 9 vetores (`u7/sweep9.sh`): `ANTES` = arquivos ausentes no HEAD `647eb3864`; `DEPOIS`: nenhum `Any`/`ignore`/`noqa`/`type: ignore`, nenhum `print` fora de string de script, nenhum TODO, nenhum código comentado. Exceções com motivo: `monkeypatch.setattr` (1, só troca `CORRELATION_INVALID_CLOSES`, constante do gate P1/R5 que não tem outra forma de exercitar) e `httpx.MockTransport` (fronteira HTTP da fachada). Os `except` foram lidos um a um: todos convertem, relançam ou registram evento; nenhum engole.
- Suíte `tests/gateway` inteira: 7440 passed, 23 failed, 54 skipped. Falhas em `test_agent_cache` (14), `test_send_multiple_images` (2), `test_telegram_*` (6) e **1 em `test_licencas_client.py::test_log_has_only_operation_status_code_and_request_id`**: ela passa isolada e na regressão focal; falha na suíte inteira porque o logger `httpx` não está em INFO (dependência de ordem com outro teste). Esta unidade só adiciona arquivos novos e não roda antes do `client` (ordem alfabética). A comparação Nina com snapshot limpo do HEAD anterior confirmou os mesmos 23 nomes de testes falhos, sem falha adicional na U7; isso sustenta a classificação como falhas preexistentes, não deixa a suíte global verde.
- Evidências: `/home/clawd/licencas-hermes-evidence/u7/` (`RED.log`, `GREEN-focal.log`, `regression.log`, `gateway-suite.log`, `mutation.log`, `ruff.log`, `diffcheck.log`, `sweep-ANTES.log`, `sweep-DEPOIS.log`, `node-vectors.txt`, `mutate.py`, `sweep9.sh`). Sem commit nem push pelo executor.

## Fechamento Nina — U7

- Reexecução independente da regressão focal de oito arquivos no venv real, UID `clawd` e `HERMES_HOME` temporário: **1.867 passed em 51,90s**; Ruff check limpo e dois arquivos já formatados (`proc_30b53672ec8b`, saída 0). Não somar com contagens das unidades anteriores.
- Revisão canônica real via Claude Sonnet `/codex:review --wait --scope working-tree`: **falhou**, `workspace routing discovery failed`, cinco reconexões, review interrompida, sem findings/revisão entregue (`proc_3ecf97315971`). A saída 0 do invocador não é aprovação. **Não há Codex PASS.**
- Auditoria independente fallback read-only confrontou contratos e portas reais, sem P0/P1 evidenciado; encontrou o P2 B2.5 registrado acima com experimento efêmero e contraexemplo. Isso não comprova A1 real nem ativação.
- Baseline da suíte global em snapshot limpo do HEAD anterior: **7.289 passed, 23 failed, 53 skipped em 327,15s** (`proc_7cc3ef3253b4`, `u7/NINA-baseline-gateway.log`). Comparação programática dos nomes: os mesmos 23 falhos na U7 e no baseline; nenhum novo e nenhum ausente. Essas falhas são preexistentes; a suíte global continua não verde. Nenhuma execução real do Portal/A1 foi feita.
- Escopo: três arquivos U7; nenhuma produção, mensagem, agenda ou credencial modificada.
