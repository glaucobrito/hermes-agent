# Licenças — isolamento do conector: U3 (porta A1 tipada)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 REQ-R2 -->

Fonte: `DELTA-ISOLAMENTO-2026-11-28.md` (U3 e fronteira G5), `A2-CONSUMER-COMPLEMENTO.md` §6-§9 e §10
(contrato `DurableBridge`), `B-EXECUTION-CONTRACTS.md` §2/§4/§5, `RPC-COMPLEMENTO-CONTRATUAL.md`,
`scripts/whatsapp-bridge/DURABLE_TRANSPORT.md` e os handlers reais `bridge.js` / `durable-inbox.js`.
Baseline: `6a1c423f1` (U2). Esta unidade entrega **somente** a porta tipada reutilizável: não implementa diário
(U4), parser (U5), textos (U6), entrada (U7), cobrança (U8), ciclo (U9) nem serviço (U10); não cria consumidor e
não ativa nada. Processo separado, não `gateway/run.py`: a porta não importa `gateway.run`, perfil, modelo nem
ferramentas.

## Arquivos (exatamente três, todos novos)

| Arquivo | Papel |
|---|---|
| `gateway/licencas_bridge.py` | `DurableBridge`, DTOs, `BridgeError`, hashes do A1 |
| `tests/gateway/test_licencas_bridge.py` | 203 testes contra um servidor HTTP loopback real (`FakeA1`) |
| `docs/plans/licencas-connector-bridge-bdd.md` | Este documento |

Nenhum arquivo existente foi alterado. DTOs e validações do cliente (`gateway.licencas_client`) são **reusados**
(`_fields`, `_text`, `_integer`, `_flag`, `_instant`, `_strict_loads`, regexes de JID/ID/hash, `MembershipAttestation`);
a config é a de U2 (`ConnectorConfig`, `_BRIDGE_URL`). Nada de regra de domínio é duplicado.

## Superfície

```text
DurableBridge(config: ConnectorConfig, *, clock=time.time, timeouts=DEFAULT_TIMEOUTS)
  health() -> DurableHealth                       GET  /health
  claim(*, limit 1..50) -> tuple[A1Lease, ...]    POST /durable/inbox/claim
  ack(envelope_id, lease_token) -> bool           POST /durable/inbox/ack
  participants() -> Participants | None           GET  /chat/<grupo configurado>
  membership(actor_jid) -> MembershipVerdict      (uma consulta + decisão; nunca levanta por falha da consulta)
  send(*, text, attempt_id, reply_to) -> SendResult   POST /send  (um pedido, attempt_id original, grupo configurado)
  receipt(attempt_id) -> SendReceipt | None       GET  /durable/send/receipt/<attempt_id>   (None = 404 unknown_attempt)
account_binding_hash(instance_id), envelope_id_for(instance, group, message_id)   # hashes do A1
```

Nenhum método aceita grupo ou conta: vêm da `ConnectorConfig` (teste de assinatura + caminho observado no servidor).

## Requisito → cenário → teste → código

| # | Requisito (fonte) | Cenário | Teste (`tests/gateway/test_licencas_bridge.py`) | Código |
|---|---|---|---|---|
| R1 | Hash conforme A1 real (DELTA; B4.4) | `sha256(JSON([...]))` igual ao `JSON.stringify` do Node | `test_hash_vectors_match_real_node_json_stringify` (vetores gerados com Node real, `evidence/u3/node-vectors.txt`) | `_sha256_json`, `account_binding_hash`, `envelope_id_for` |
| R2 | Conta/binding sempre os configurados | binding da config ≠ hash da conta → recusa antes de qualquer E/S | `test_config_with_binding_hash_that_is_not_the_account_hash_*` | `DurableBridge.__init__` |
| R3 | `bridge_url` restrito a loopback | `example.invalid`, `https`, sem porta, `localhost`, caminho, userinfo → `SCOPE bridge_url` | `test_non_loopback_or_unusual_bridge_url_is_refused`, `test_constructor_requires_the_validated_connector_config` | `__init__` (reusa `cc._BRIDGE_URL`) |
| R4 | Limites/timeouts estritos (B4.3) | saúde 2 s; claim/ack/recibo/chat 10 s; envio 75 s; conexão 2 s; prazo total por pedido | `test_default_timeouts_follow_the_contract`, `test_health_timeout_is_transient`, `test_slow_drip_response_hits_the_total_deadline`, `test_ack_timeout_is_transient_and_not_repeated` | `Timeouts`, `_exchange` (`asyncio.timeout`) |
| R5 | `/health`: 19 chaves de `durable.stats()`, tipos, `durable.enabled=false` | DTO tipado; chave a mais/menos/tipo errado → `MALFORMED`; durável desligado → `REFUSED durable_disabled` | `test_health_*` (11 grupos) | `_health`, `DurableStats`, `DurableHealth.blocking_reason` |
| R6 | Saúde fecha só integração protegida (B5.1/B5.2) | `not_connected`, `quarantined`, `account_mismatch`, `account_unbound`, `durable_degraded`, `scope_count` | `test_health_blocking_reason_per_failed_check`, `test_health_not_connected_blocks` | `blocking_reason` |
| R7 | Claim: lease tipado, envelope de 16 chaves, ordem preservada | `A1Lease`/`A1Envelope`/`A1Attachment`/`A1Quote` | `test_claim_sends_exact_body_and_returns_typed_leases`, `test_claim_preserves_order_attachment_and_quote` | `_leases`, `_lease`, `_envelope` |
| R8 | Envelope fora do esquema → `envelope=None` sem perder os outros leases (E0) | sem `participant`, tipo errado, schema v2, chave extra, `envelope_id` divergente | `test_claim_invalid_envelope_yields_none_and_keeps_other_leases` | `_lease` |
| R9 | Lease malformado ou lista incoerente → `MALFORMED` | token curto, contagem 0/bool, duplicado, mais itens que o limite, chave extra | `test_claim_malformed_lease_list_is_malformed`, `test_claim_response_with_extra_top_level_key_is_malformed` | `_leases` |
| R10 | Escopo: grupo/conta divergentes não são consumidos (E2: sem ack, sem tombstone) | envelope de outro grupo ou outra conta → `SCOPE scope_drift`; nenhum ack | `test_claim_with_envelope_of_other_group_or_account_is_scope_drift_not_ack` | `claim` |
| R11 | Integridade do `envelope_id` (E3) exposta, não decidida aqui | `A1Envelope.integrity_ok` | `test_claim_sends_exact_body_*` | `A1Envelope.integrity_ok` |
| R12 | Matriz de erros do A1 | 409 `account_mismatch`, 503 `account_*`/`durable_quarantined`, 404 `durable_transport_disabled`, 400, 500 | `test_claim_error_matrix`, `test_ack_environment_failures_raise` | `_raise_status`, `KNOWN_ERROR_CODES` |
| R13 | Ack por último e idempotente | `acked`/`already_acked` → `True`; 409 lease_*, 404, 500 interno → `False`; resto levanta; 200 incoerente nunca vira "acked" | `test_ack_*` | `ack`, `_ack_ok` |
| R14 | Membership vazia/erro/inconclusiva ≠ ator ausente; ambos negam atestado | lista vazia, `isGroup=false`, HTTP≠200, item fora da forma, domínio diferente, prazo, bridge fora → `UNAVAILABLE`; só lista conclusiva sem o ator → `NOT_MEMBER` | `test_membership_*` (incl. fallback real `participants: []` do handler `/chat`) | `_fetch_participants`, `Participants.verdict` |
| R15 | Preservar timestamp e TTL 10 s do atestado | `checked_at` = instante da consulta (antes do pedido); 10,000 s ainda vale, 10,001 s não; relógio para trás nega | `test_participants_snapshot_expires_after_ten_seconds`, `test_participants_fetch_preserves_query_instant_and_reuse_inside_ttl`, `test_membership_member_has_attestation_with_query_timestamp` | `ATTESTATION_TTL_S`, `Participants.verdict` |
| R16 | Sem inventar telefone/@lid/nome/participação | verdito só tem `kind`, `attestation`, `reason`; JID `@lid` só com lista `@lid` | `test_membership_verdict_carries_no_phone_and_no_name`, `test_membership_lid_actor_*` | `MembershipVerdict` |
| R17 | Envio: tentativa original, grupo configurado, corpo exato, byte a byte | corpo `chatId/message/attempt_id` (+`replyTo` só quando pedido); Unicode intacto | `test_send_confirmed_*`, `test_send_with_reply_to_*`, `test_send_group_is_always_the_configured_one` | `_send_body`, `send` |
| R18 | Saída tipada diferencia confirmed / delivery_unknown / in_progress / conflict / no_response | 200, 502 e 409 `delivery_unknown`, 409 `attempt_in_progress`, 409 `attempt_conflict`; replay de tentativa confirmada | `test_send_typed_domain_outcomes_are_returned_not_raised`, `test_send_replay_of_same_attempt_*` | `_send_result` |
| R19 | Unknown não vira retry automático | timeout, rede, redirect, HTML, JSON incompleto, `attempt_id` trocado, 500/502 sem forma → `NO_RESPONSE`; exatamente um `POST /send` | `test_send_timeout_is_outcome_unknown_never_repeated`, `test_send_unproven_response_is_no_response_and_single_post`, `test_send_redirect_is_not_followed` | `send`, `_no_response` |
| R20 | Nada saiu → erro definitivo tipado | 403 `chat_not_configured`, 422 `reply_target_*`, 503 `not_connected`/`account_*`/quarantine, 409 `account_mismatch`, 500 `ledger_persist_failed`, 400, 413; recusa de conexão → `UNREACHABLE` | `test_send_definitive_nothing_sent_statuses_raise_with_code`, `test_send_connection_refused_is_unreachable_*` | `_send_result`, `send` |
| R21 | Tamanho/formato de entrada antes da rede | `attempt_id` fora de `[A-Za-z0-9._:-]{8,128}`, texto vazio, `replyTo` inválido, 65.537 unidades UTF-16, corpo > 100 KB (limite do `express.json()`, P2 conhecido do A1), substituto solitário | `test_send_invalid_or_oversized_input_refused_before_network`, `test_send_accepts_the_largest_ascii_message_*` | `_send_body` |
| R22 | Recibo: 404 só quando `unknown_attempt`; chat de outro grupo; `confirmed` coerente | 200 nos três estados; 404 `durable_transport_disabled`/HTML é erro, não `None`; `chat_jid` divergente → `SCOPE`; ids ≠ `chunks_total` → `MALFORMED` | `test_receipt_*` | `_receipt`, `receipt` |
| R23 | Receipt replay sem envio | `send` + dois `receipt`: um só `POST /send`; após `delivery_unknown` nada é reenviado | `test_receipt_replay_never_sends`, `test_receipt_after_unknown_send_stays_delivery_unknown_without_new_send` | `receipt` (somente `GET`) |
| R24 | Cabeçalhos, proxy, cookie, credenciais | `Host` loopback, `Accept: application/json`, `Accept-Encoding: identity`, UA fixo; sem `Cookie`/`Authorization`/proxy mesmo com `HTTP_PROXY` e `Set-Cookie`; capability/HMAC nunca saem | `test_headers_are_minimal_and_carry_no_credentials_or_cookies` | `__init__` (`trust_env=False`, jar vazio) |
| R25 | Redirect, content-type, compressão, tamanho, JSON estrito | 3xx nunca seguido (nem para loopback); `text/html`, `xml`, `gzip`, chave duplicada, `NaN`, BOM, UTF-8 inválido, corpo > teto → `MALFORMED` | `test_content_handling_failures_are_malformed`, `test_redirect_is_never_followed_even_to_loopback` | `_exchange` |
| R26 | Nenhum log/erro/repr com texto, JID, IDs, tokens ou segredo | `caplog` em DEBUG, `str`/`repr` de erros e DTOs, linha de log única `route/status/code`; o log do `httpx` com a URL (grupo, tentativa) é filtrado | `test_errors_logs_and_reprs_leak_*`, `test_log_lines_only_carry_event_route_status_and_code` | `_failure`, `_UrlLogFilter`, `repr=False` |
| R27 | Sem fallback legado nem agente | ciclo completo toca só as seis rotas; `/send` sempre com `attempt_id`; fonte sem `/messages`, `/edit`, `/send-media`, `/typing`, sem `environ`/`HERMES_HOME`/imports de perfil | `test_full_cycle_uses_only_the_contracted_routes_*`, `test_source_has_no_legacy_route_literals_*` | todo o módulo |
| R28 | Importar não faz E/S | subprocesso: só `gateway.licencas_bridge` entra no conjunto de módulos do projeto; ambiente intacto | `test_import_has_no_side_effects_*` | — |
| R29 | Ciclo de vida | `aclose` idempotente; chamada após fechar → `REFUSED closed` sem E/S | `test_aclose_is_idempotent_and_blocks_further_calls` | `aclose`, `_exchange` |

## Decisões e justificativas de exceção

* **Relógio e timeouts injetáveis** (`clock`, `timeouts`): única injeção, só para provar o TTL de 10 s e os prazos sem
  dormir no teste; os padrões são os do contrato e nenhum arquivo, variável ou config os altera. **Não há dublê de
  `httpx` nem de transporte**: todos os testes usam TCP real contra `FakeA1`.
* **Uma conexão por pedido** (`max_keepalive_connections=0`): um `POST /send` jamais reutiliza socket que o A1 pode ter
  fechado, o que criaria um resultado incerto artificial. **Mutação sobrevivente** (`mutation.log`, 9/10 mortas): trocar para
  keep-alive não é detectado, porque o `FakeA1` (HTTP/1.0) sempre fecha a conexão; esta propriedade não está provada por teste.
* **Códigos de erro em lista fechada** (`KNOWN_ERROR_CODES`): texto livre do corpo de erro nunca chega a exceção, log ou repr.
* **`ack` devolve `bool`** (contrato B06): lease inválido/vencido, envelope desconhecido e 500 interno são "não deu ack, volta
  e repete"; falhas de ambiente (quarentena, `account_mismatch`, 400, prazo) levantam.
* **Telefone nunca é atestado** nesta porta. A2 B4.5 prevê `PhoneAttestation` para JID de número presente na lista e ele mesmo
  aponta a alternativa conservadora (nunca atestar, identidade pendente); a instrução da missão ("não inventar @lid/telefone")
  e o risco declarado resolvem pela alternativa conservadora. Reabrir só com decisão explícita.
* **`checked_at` = instante imediatamente antes do pedido** a `/chat`: o atestado nunca parece mais novo que a consulta.
* **Filtro no logger `httpx`** (`_UrlLogFilter`): instalado por instância no `__init__`, removido no `aclose`, descarta apenas
  linhas que citam a URL desta bridge. Achado real do teste de vazamento: o `httpx` registra em INFO a URL com grupo e `attempt_id`.

## Evidência e comandos

Diretório `/home/clawd/licencas-hermes-evidence/u3/`: `RED.log` (módulo ausente), `GREEN-*.log`, `mutation.log`,
`sweep-ANTES.log` / `sweep-DEPOIS.log` (`sweep9.sh`), `node-vectors.txt`, `ruff.log`, `regression-*.log`, `ULTIMO-COMANDO.txt`.

```bash
export HERMES_HOME=$(mktemp -d)   # nunca .hermesprod
PY=/home/clawd/.local/share/hermes-agent/venv/bin/python
$PY -m pytest -o addopts= -q tests/gateway/test_licencas_bridge.py -p no:cacheprovider
$PY -m pytest -o addopts= -q tests/gateway/test_licencas_client.py tests/gateway/test_licencas_connector_config.py \
    tests/gateway/test_whatsapp_group_gating.py -p no:cacheprovider
$PY -m ruff check gateway/licencas_bridge.py tests/gateway/test_licencas_bridge.py
git diff --check
/home/clawd/licencas-hermes-evidence/u3/sweep9.sh
```

## Limites NÃO implementados / NÃO provados

* **Nada disto é produção.** Nenhum job, mensagem, credencial, conta, QR, auth-state, cron, serviço ou ambiente real foi
  tocado. Sem deploy, sem push, sem commit. Registro no Portal não prova consumidor.
* `FakeA1` reproduz o contrato dos handlers reais (status, corpos, validações, ledger) com payloads sintéticos; **não é o
  Express nem o Baileys reais**. A prova contra o `bridge.js` em execução (e contra um WhatsApp real) não existe: o único
  vetor verificado contra o Node real é o dos hashes. Divergência futura entre o `FakeA1` e o A1 só aparece num smoke com o
  bridge de verdade.
* Sondas H4 (`POST /edit` de escopo), H5 (stat do binding) e H6 (rota de recibo `lic-probe-…`) de A2 §7 **não** estão aqui:
  tocam a rota legada ou o disco e pertencem à unidade de ciclo/saúde (U9). A porta expõe só H1-H3 (`blocking_reason`).
* Não há diário (U4), parser (U5), textos (U6), tombstone, ordem E0-E9 (U7), cobrança/`claimDue`/`prepareIntent` (U8),
  recuo/ciclo/`stop` (U9) nem serviço systemd (U10). `integrity_ok` e o filtro E4 (forma de `participant`/`message_id`
  exigida pelo banco) são decisões da entrada, não desta porta (a porta aceita o `JID_RE` do A1).
* O texto de `/send` é limitado a 100 KB de corpo (P2 conhecido do A1); `fit_text` (B6.1, 12.000 bytes para a fachada) é da
  unidade de entrada.
* `G5-root universal` segue **aberto**: root lê arquivos, memória e substitui código; esta unidade não fecha nem renomeia
  esse gate. Principals/policies vazios, A1/manifesto não adotados e B2 remoto não publicado seguem bloqueando ativação.
* Revisão canônica `/codex:review` real desta unidade **não** foi executada; Nina assume review, push e deploy.
