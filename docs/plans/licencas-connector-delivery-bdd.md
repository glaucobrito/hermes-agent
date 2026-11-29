# Licenças — isolamento do conector: U8 (cobrança do grupo)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 REQ-R2 -->

Fonte: `RETOMADA-CONSUMIDOR-2026-11-28-U8.txt`, `DELTA-ISOLAMENTO-2026-11-28.md` (U8 cobrança separada de U9 ciclo; a decomposição do DELTA prevalece sobre o
A2c-4 do complemento), `A2-CONSUMER-COMPLEMENTO.md` (B4.3, B4.7, B4.9, B4.10, B4.12, B4.13, B5/B7, §10 e §12.5 D01–D28), `B-EXECUTION-CONTRACTS.md` §4/§5,
`RPC-COMPLEMENTO-CONTRATUAL.md` §1.5, `DECISOES-GLAUCO-2026-11-27.md` (D0–D4) e os tipos reais de `licencas_client`, `licencas_connector_config`,
`licencas_bridge`, `licencas_journal`, `licencas_messages` e `licencas_inbound` (U7, só leitura).
Baseline: HEAD `6549bcc19971006e3f9409e5cedfe849150fe7f3` (U7 publicada), regressão focal 1867 testes verdes. Esta unidade entrega **somente** a cobrança:
`LicencasDelivery.deliver_one` e `LicencasDelivery.reconcile`. Não há sondas, laço, saúde ativa, serviço (U9/U10), HTTP/CLI/listener, LLM, modelo, sessão, memória,
ferramentas, cron, credencial, produção nem mensagem real.

**Decisão do owner lida (28/11/2026), G5:** isolamento do grupo com administrativo mantido; root/agente administrativo pode ler. Confirmado na leitura antes de
editar: este módulo não tem segredo, não lê ambiente, arquivo nem perfil; recebe cliente, bridge e diário já construídos. Não se alega isolamento universal.
Credenciais e produção seguem não autorizadas; backend B2, principals/policies, A1/manifesto, janela e prova ponta a ponta continuam gates. P2 de U7 (24 h antes do RPC
de consulta/replay) registrado e **não** tocado aqui.

## Arquivos (exatamente três, todos novos)

| Arquivo | Papel |
|---|---|
| `gateway/licencas_delivery.py` | `DeliveryStep`, `DeliveryResult`, `DeliveryEvidence`, `ReconcileStatus`, `ReconcileResult`, `LicencasDelivery.deliver_one/reconcile` |
| `tests/gateway/test_licencas_delivery.py` | Pipeline com `LicencasClient` real sobre `httpx.MockTransport`, `DurableBridge` real contra o servidor HTTP loopback sintético da U3 (`FakeA1`), `LicencasJournal` real em `tmp_path` (fsync real), `Clock` e `sleep` injetados |
| `docs/plans/licencas-connector-delivery-bdd.md` | Este documento |

Nenhum arquivo existente é alterado. Reutiliza sem copiar: `lc.WorkerContext/AttemptRef/OwnerMembership/ConfirmedReceipt/DeliveryUnknownReceipt`, os tipos de erro do
cliente e `LicencasAction`, `lb.DurableBridge.participants/send/receipt`, `lb.Participants.verdict`, `lb.DurableHealth.blocking_reason`, `lj.LicencasJournal`,
`msg.delivery_window_open/MAX_OUTBOUND_CHARS`. Um teste de AST proíbe redefinir validadores, janela, DTOs, transporte ou diário aqui.

## Superfície

```python
class DeliveryStep(Enum): HANDLED; IDLE; WINDOW_CLOSED; BLOCKED
@dataclass(frozen=True, slots=True)
class DeliveryResult: step; next_window_at: str | None = None; reason: str | None = None
@dataclass(frozen=True, slots=True)
class DeliveryEvidence: account_proven: bool; health: DurableHealth; health_read_at: datetime
class ReconcileStatus(Enum): COMPLETE; PENDING; BRIDGE_UNAVAILABLE
@dataclass(frozen=True, slots=True)
class ReconcileResult: status; settled: int; remaining: int; needs_reconcile: int
class LicencasDelivery:
    def __init__(self, *, client, config, bridge, journal, clock, sleep=asyncio.sleep) -> None: ...
    async def deliver_one(self, *, evidence: DeliveryEvidence) -> DeliveryResult: ...
    async def reconcile(self) -> ReconcileResult: ...
```

### Interpretações (desvios do §10 legado, todos fail-closed)

1. **Evidência explícita (`DeliveryEvidence`).** O §10 legado tem `deliver_one(self)` sem argumentos e não diz como entram a conta provada (H5) e a saúde local. Escolha mínima:
   argumento **obrigatório, só por nome e sem padrão** `evidence`. `account_proven` só deve ser `True` quando o U9 provar H5 por fonte validada; `DurableHealth.account_bound`
   **não** prova H5 (teste D27 com bridge saudável e `account_bound=True`). Qualquer coisa que não seja um `DeliveryEvidence` bem-tipado bloqueia (`evidence_invalid`) com zero chamadas.
   Sem `stat`/`open`, sem fonte de configuração paralela, sem sondas nesta unidade. A leitura de saúde (≤ 5 s) é do U9; U8 só confere idade e `blocking_reason`.
2. **Retorno de `reconcile` tipado.** O §10 legado devolve `int`. Aqui `ReconcileResult` com `status`: `BRIDGE_UNAVAILABLE` ⇒ o ciclo **não** chama `deliver_one` nesta passada
   (D25); `PENDING`/`COMPLETE` não impedem cobrança. Sem `bool` de sucesso. Qualquer `BridgeError` do recibo (inclusive resposta fora do contrato ou escopo) interrompe a passada e vira
   `BRIDGE_UNAVAILABLE`: com bridge que não responde dentro do contrato não se cobra nova.
3. **`DeliveryResult.reason`** (acréscimo ao legado) diz ao ciclo por que `BLOCKED`: `evidence_invalid`, `account_unproven`, `health_blocked`, `health_stale`, `journal_unavailable`
   ou `facade_<action>` (`back_off`, `unavailable`, `outcome_unknown`, `do_not_retry`, `retry_same_attempt`, `resend_fresh_auth`) conforme `LicencasAction` do erro. `WINDOW_CLOSED`
   com `next_window_at` só quando o banco o devolve; gate local fechado devolve `WINDOW_CLOSED` sem instante e sem nenhuma chamada.
4. **Timeout/`in_progress` do `/send`:** o B4.9 diz "se não resolver, `send_timeout`"; a missão U8 diz "diário permanece se irresolvido". Vale a missão (mais recente e mais conservadora):
   consulta a cada 2 s por até 30 s (16 consultas, 15 sleeps), **sem confirm** se irresolvido; a entrada fica e o `reconcile` resolve depois. Um 404 de recibo durante a espera
   também não é resolução (não se inventa desfecho enquanto o `/send` pode estar em voo).
5. **`DurableBridge` sem transporte injetável.** A missão pede `DurableBridge` real sobre `httpx.MockTransport`, mas o construtor da U3 não aceita transporte (só `ConnectorConfig`,
   `clock`, `timeouts`). Os testes seguem a U7: bridge real contra o servidor HTTP loopback sintético `FakeA1`; só a fachada usa `MockTransport`.
6. **`config`** é recusado se não for `LicencasClientConfig`; o escopo (grupo, conta, epoch) vem do cliente/bridge já configurados, sem segunda fonte.
7. **Recibo confirmado:** o `ConfirmedReceipt` usa os IDs e o `updated_at` do `GET` do recibo (nunca do corpo do `/send`) e o `intent_hash` do intent/diário. IDs do recibo diferentes dos
   do `/send` não são confirmados (`receipt_mismatch`, entrada fica, reconcile decide).
8. **`_repeat` (busy 3×, replay 1×)** é uma réplica de 12 linhas do método privado da U7 (não existe versão pública e a U7 não pode ser refatorada nesta missão): dívida P3 registrada.

## Invariantes (B4.10/B4.13) e onde cada um é provado

| Invariante | Teste(s) |
|---|---|
| Ordem claim → (membership) → prepare → diário (fsync) → `/send` → recibo → confirm → apagar; entrada já em disco quando o `/send` chega | `test_d01_happy_path_…`, `pending_at_send` |
| `claimDue` limit 1/lease 60; tentativa só do Claim, nunca gerada | `test_d01_*` (payload), `test_d01_the_a1_never_receives_an_attempt_the_gateway_made_up`, `test_s_module_has_no_io_secret_network_or_attempt_generation`, `test_d21_property_*` |
| D02/D03/D04: membership do dono `True`/`False`/`None`; `@lid` sem telefone | `test_d02_*`, `test_d03_*`, `test_d04_*` (4 listas inconclusivas, lid) |
| D05: sem menção/`replyTo`; corpo com 3 chaves; texto byte a byte | `test_d05_*`, `test_d01_*`, `test_s_single_send_call_site_without_reply_to_or_mention` |
| D06/D07: gate local da janela (sáb/dom/18:00:00/07:29:59/noite; 07:30:00 e 17:59:59 abertos; UTC não governa) zero chamadas; fila vazia | `test_d06_*`, `test_d07_*`, `test_g_window_check_wins_…` |
| D08: relógio < `send_before − 0,5 s` (estrito; 0,5 s bloqueia, 0,501 s envia; vencido) | `test_d08_*` |
| D09: texto ≤ 3500 e com token (3500 envia, 3501 não) | `test_d09_*` |
| D10/D11: `/send` 502/409 `delivery_unknown` (parcial/sem IDs), 503/500/403/409/400 e bridge fora ⇒ confirm de incerteza e **um** `/send`; `attempt_conflict` ⇒ defeito | `test_d10_*`, `test_d11_*` |
| D12/D13: timeout ⇒ só consulta de recibo; `in_progress` por 30 s ⇒ diário fica, zero segundo `/send`; recibo ausente/divergente não confirma | `test_d12_*`, `test_d13_*` |
| D14–D17: prepare `window_closed`, 409 stale (6 códigos) com confirm em melhor esforço, `delivery_unknown`/404, busy (mesma tentativa; teto `lease_until − 2 s`), replay 1×, timeout 2×, 429/ConnectError/401/403/400/resposta malformada | `test_d14_*`…`test_d17_*`, `test_b47_prepare_*`, `test_b47_claim_*` |
| D18–D20: confirm `receipt_conflict`/`fence_stale`/`intent_missing`/404 ⇒ apaga + alerta; `epoch_stale` ⇒ `needs_reconcile` sem retry; auth/transitório/400/timeout/malformado ⇒ preserva com log tipado; busy 3×; replay 1×; sucesso (`confirmed`/`already_confirmed`/`recorded_unknown`) apaga | `test_d18_*`, `test_d19_*`, `test_d20_*`, `test_b47_confirm_*`, `test_confirm_success_*`, `test_recorded_unknown_*` |
| D21: propriedade (60 jobs, falhas aleatórias semeadas em fachada e bridge): no máximo um `/send` por tentativa e por job, todo `attempt_id` enviado veio de um Claim, tráfego só nas rotas permitidas | `test_d21_property_*`, `assert_only_allowed_traffic` |
| D22–D26: reconcile (404 ⇒ `gateway_restart`; confirmed 2 IDs ordem + `updated_at` + `intent_hash` do diário; unknown parcial/`gateway_restart`; `in_progress` espera; bridge fora ⇒ entrada fica e `BRIDGE_UNAVAILABLE`; fora da janela; diário ilegível levanta; processo novo sobre o mesmo diretório) | `test_d22_*`…`test_d26_*`, `test_reconcile_*` |
| D27: conta não provada ⇒ zero chamadas, mesmo com `account_bound=True`; evidência ausente/mal tipada/saúde ruim/velha (5,0 s ok, 5,001 s não, futuro não) ⇒ zero chamadas | `test_d27_*`, `test_g_*` |
| Revalida prazo/janela/saúde depois de qualquer operação que consuma tempo (persistência) | `test_g_health_goes_stale_…`, `test_g_deadline_expires_while_persisting_…`, `test_g_window_closes_while_persisting_…` |
| fsync falho ⇒ zero envio; conflito de diário ⇒ zero envio; falha de `clear` não vira sucesso e o reconcile resolve | `test_j_*` |
| Cancelamento propaga de cada `await` (claim, membership, prepare, send, recibo, confirm, sleep do polling, reconcile) e preserva o diário; processo novo reconcilia sem segundo `/send` | `test_c_*` |
| D28: logs só `event/operation/status/code/count`; zero texto, token, JID, telefone, `job_id`, `attempt_id`, ID de mensagem, hash; nenhuma mensagem de erro/saúde/progresso no grupo | `test_d28_*` |
| Sem E/S, rede, segredo, ambiente, geração de UUID, `print`/`open`; um único call site de `.send(…, reply_to=None)`; sem rota legada; sem redefinir existentes; relógio ingênuo recusado | `test_s_*` |

## Mutações críticas executadas (evidência em `/home/clawd/licencas-hermes-evidence/u8/mutations-round{1,2}.txt`)

32 mutações reais aplicadas uma a uma ao módulo (restaurado depois; sha256 conferido), todas mortas pela suíte: sem diário antes do send; sem rechecagem pós-persistência; margem de
0,5 s removida; sem gate de janela; conta não provada ignorada; saúde velha aceita; `reply_to` presente; `epoch_stale` apagando; reconcile sem confirmar 404; polling sem limite;
reenvio no timeout; vazamento de `attempt_id` em log; falha de confirm apagando entrada; membership inconclusivo como `False`; texto sem token; limite de texto +1; busy sem teto de
lease; reconcile ignorando bridge fora; unknown parcial como transporte; falha de diário sem bloqueio; limit 2; lease 30; tentativa trocada; cancelamento engolido; janela no
reconcile; reconcile tentando `needs_reconcile`; busy 4×; polling sem espera; IDs de recibo sem conferência; clear antes do confirm; gate pelo lease; membership `False` como `None`.
As mutações rodaram sobre o texto anterior ao `ruff format` (semântica idêntica).

## Limites e dívida (P2/P3, sem rodada extra)

* **Método de liquidação parcial (`partial_send`) não está provado contra o A1 real.** Os testes provam o mapeamento com recibo/`/send` sintéticos (D10/D22); a
  semântica de partial settlement do A1 real e do banco continua gate, não é alegada como provada por mocks.
* **O A1 real ainda é sintético:** `FakeA1` reproduz status/corpos de `DURABLE_TRANSPORT.md`, não o `bridge.js`. Fachada real, B2 aplicado e ponta a ponta continuam gates.
* **Evidência de H5/saúde é contrato com o U9**: U8 não prova conta nem lê saúde; se o U9 passar `account_proven=True` sem validar, U8 acredita (fail-closed só para o que ele recebe).
* Entrada `needs_reconcile` exige operador/U9 (a operação `receipt_reconcile` não existe por HTTP); U8 só a conta e nunca a tenta.
* Se o confirm de incerteza em melhor esforço falhar depois do prepare, a entrada não existe no diário e o lease/banco decidem (`delivery_unknown` por lease com intent) — comportamento do B2.
* `_repeat` duplicado da U7 (P3). Arquivo de teste grande (~2,2 mil linhas após `ruff format`); coeso (um módulo, uma fixture), sem divisão.
* G5-root universal continua aberto; esta unidade não o fecha nem o renomeia.

## Fechamento Nina — 29/11/2026

- Executor real: Claude Code Sonnet, sessão retomada; três arquivos novos, sem produção.
- Reexecução Nina como clawd e venv real: regressão focal **2034 passed in 56.41s**; Ruff check e format check aprovados.
- Auditor canônico: `/codex:review --wait --scope working-tree` dentro Claude Code foi executado; falhou com `workspace routing discovery failed` e review interrompida. **Não há Codex PASS.**
- Fallback independente read-only em contexto fresco: nenhum P0/P1; 58 testes complementares passaram. Nina inspecionou gates, persistência, envio único e confirmação. Isso não substitui o gate canônico: fechamento/publicação da U8 e início da U9 permanecem pendentes; sem ativação.
- Retomada: nova tentativa canônica voltou a falhar com `workspace routing discovery failed`, cinco rodadas de reconexão, sem findings/veredito. Readiness via `codex-companion.mjs setup --json`: `ready=false`; CLI 0.167.1 disponível, descoberta de autenticação pelo app-server falhou com o mesmo erro. Não comprova credencial inválida; nenhuma credencial/configuração foi alterada.
- Verificador estrutural canônico foi executado sobre base..HEAD e retornou FAIL (arquivos sem teste/funções grandes); esse intervalo exclui os três arquivos U8 ainda não commitados e não constitui avaliação da U8. Inspeção explícita do delta staged: whitespace limpo; AST da implementação sem funções acima de 50 linhas; dois testes acima desse tamanho (72/52 linhas); scan focal sem marcadores operacionais proibidos, apenas strings usadas pelo próprio teste de higiene. Suíte global/baseline não foram avaliados nesta passagem.
- Dívida P2, dono U8: `gateway/licencas_delivery.py:255–283,345–353` pode chamar prepare/retry após a janela fechar durante claim/membership. Banco e gate final continuam impedindo envio. Critério de resolução: cenário 17:59:59 → claim consome 2 s deve produzir zero prepare após 18h. Não abre nova rodada nesta unidade.
- Dívida P2, dono U8: `gateway/licencas_delivery.py:464–493` verifica orçamento do polling depois do GET; duração da última consulta pode exceder 30 s. Critério: teste de relógio/timeout impondo orçamento total restante; sem reenvio. Não abre nova rodada nesta unidade.
- Dívida P3 `_repeat`, dono manutenção U7/U8: consolidar helper público quando ambas as unidades puderem ser alteradas, mantendo testes de busy/replay. Sem refactor nesta missão.
- Limite da evidência de restart: recriação de objetos sobre o diário real, não kill de subprocesso nem queda elétrica. B2/A1 real, liquidação parcial e release permanecem gates.

## Comandos (venv `/home/clawd/.local/share/hermes-agent/venv`, `HOME=/home/clawd`, `HERMES_HOME` temporário)

```bash
pytest -o addopts= -q -p no:xdist -p no:cacheprovider tests/gateway/test_licencas_delivery.py
pytest -o addopts= -q -p no:xdist -p no:cacheprovider tests/gateway/test_licencas_{delivery,inbound,messages,reply_parser,journal,bridge,client,connector_config}.py tests/gateway/test_whatsapp_group_gating.py
ruff check gateway/licencas_delivery.py tests/gateway/test_licencas_delivery.py
ruff format --check gateway/licencas_delivery.py tests/gateway/test_licencas_delivery.py
git diff --check; git status --short
```

## Auditoria Codex canônica — 29/11/2026 (`/codex:review --wait --scope working-tree`, concluída)

Resultado literal (thread `01a226b6-e2f7-7242-baa4-26d197c4290d`, alvo "working tree diff"): "The patch can send a notice to the wrong group if its dependencies are configured for different
scopes, and a conflicting attempt can later be confirmed with unrelated receipt IDs. The prepare and polling loops also fail to enforce their documented time limits." Cinco achados: 1 P1 + 4 P2.
Isto substitui a nota anterior de falha de roteamento; **não há Codex PASS**: a correção abaixo é da U8 e o delta final volta a `/codex:review` (Nina).

### P1 — escopo cliente/bridge divergente (`licencas_delivery.py`, construtor) — **corrigido e reauditado, sem P0/P1 no delta final**

* Risco: cliente configurado para o grupo A e bridge para o grupo B; o cliente valida o intent para A, mas `DurableBridge.send` posta em B e o recibo é confirmado como de A.
* RED (`/home/clawd/licencas-hermes-evidence/u8/p1-red.txt`): 4 testes `test_s_{bridge,client}_scope_differing_*` (outro grupo / outra conta) falharam com `DID NOT RAISE ValueError`; os 2 de controle passaram.
* Correção: o construtor compara `group_jid`, `instance_id` e `account_binding_hash` do `LicencasClient` e `group_jid`/`instance_id` da `DurableBridge` com o `config` injetado e levanta `ValueError`
  (sem grupo/conta na mensagem) antes de qualquer `deliver_one` ou `reconcile`. Sem `getattr`, sem valor padrão, sem escopo hardcoded.
* Interpretação/limite: nem `LicencasClient` nem `DurableBridge` expõem o escopo publicamente e U2-U7 não podem ser alteradas aqui; a conferência lê `client._config`, `bridge._group` e `bridge._instance`
  (renomeio = `AttributeError` na construção, nunca aceitação silenciosa). Dívida P3, dono U2/U3: expor propriedade pública de escopo e trocar a leitura. A bridge não guarda `account_binding_hash`; ele
  é derivado do `instance_id` na construção da bridge, então a igualdade de `instance_id` o cobre.
* Resultado GREEN: delivery 172 testes (6 de escopo); regressão focal dos oito módulos + `test_whatsapp_group_gating.py`: **2039 passed in 55.78s**; Ruff check e format check limpos; `git diff --check` limpo.

### P2 abertos (não corrigidos nesta rodada; severidades mantidas; não bloqueiam a correção do P1)

| # | Achado Codex (`licencas_delivery.py`) | Dono | Risco | Critério de resolução |
|---|---|---|---|---|
| P2-1 | `attempt_conflict` do `/send` seguido de confirmação de incerteza com falha transitória deixa a entrada `pending`; `reconcile()` pode confirmar IDs de recibo de outro payload com o hash do intent atual (~423-427) | U8 | Recibo de payload diferente confirma intent errado (D10/D22) | Entrada em conflito fica fora da reconciliação automática (`needs_reconcile`); teste com conflito + falha transitória + `reconcile()` sem `confirm_receipt` |
| P2-2 | Janela 07:30-18:00 não é rechecada antes de cada `prepareIntent` (claim/membership/retry consomem tempo) (~345-349) | U8 | RPC fora da janela; o gate final de `/send` e o banco impedem envio | Cenário 17:59:59 + claim de 2 s: zero `prepareIntent` após 18:00 |
| P2-3 | Lease cutoff (`lease_until − 2 s`) checado antes do backoff `busy`, não depois (~350-354) | U8 | `prepareIntent` após o cutoff do lease; sem envio (gate final) | Teste: `busy` perto do cutoff; após o `sleep` o cutoff é rechecado e não há novo prepare |
| P2-4 | Polling de recibo (30 s/2 s) checa o orçamento só depois do GET e dorme sempre 2 s (~488-493) | U8 | Última consulta passa de 30 s (até +10 s de timeout da bridge); sem reenvio | Sleep e GET limitados ao orçamento restante; teste com relógio/timeout |

Os P2-2 e P2-4 já constavam como dívida no "Fechamento Nina"; P2-1 e P2-3 são novos. Nenhum foi reclassificado nem expandido; resolução em rodada própria definida por Nina.

### Fechamento Nina após correção do P1

Auditor real: Codex CLI via `/codex:review --wait --scope working-tree` dentro do Claude Code, sessão `d277646b-95c1-4483-9469-2fadaeb1ab7d`, processo `proc_153852d7f5be`. Alvo literal: `working tree diff`. Resultado literal: "Automatic reconciliation can confirm a receipt that delivery already identified as disputed. Prepare retries and receipt polling also fail to enforce their documented time limits."

O resultado final contém somente os quatro P2 acima, agora localizados em 625–628 (recibos disputados, incluindo divergência detectada em `_confirm_sent`), 359–363 (janela), 364–368 (lease) e 502–507 (polling). Nenhum P0/P1 reportado. Não se declara ausência de achados: revisão aceita com débitos pela política vigente, sem rodada de correção dos P2/P3.

Executor: Claude Code. Nina conferiu o delta do fix, executou Ruff check/format e diffcheck (verdes), e reexecutou independentemente o módulo delivery como clawd no venv canônico e HERMES_HOME temporário: `172 passed in 11.76s`. Regressão focal registrada do executor: `2039 passed in 55.78s`; não equivale a suíte global nem a prova de produção.

Decisão: U8 apta a commit/push dos três arquivos, sem ativação, deploy, mensagem real ou replay. Próxima unidade: U9, preservando os gates BackendB2, principals/policy, A1, manifesto e prova; G5-grupo/admin aceito, sem promessa de G5-root universal.
