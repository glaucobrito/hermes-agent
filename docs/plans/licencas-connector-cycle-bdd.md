# BDD — ciclo do conector de Licenças (U9)

Classificação: `full` (isolamento do conector, DELTA-ISOLAMENTO-2026-11-28 U9). Escopo de escrita exato: `gateway/licencas_connector.py`,
`tests/gateway/test_licencas_connector.py` e este arquivo. Nenhum arquivo U2-U8 é alterado. Sem produção, sem rede de negócio, sem mensagem real, sem
credencial, sem configuração, serviço, cron ou deployment (U10). Nenhum Codex PASS é declarado aqui: o gate canônico é da Nina.

Fontes: `A2-CONSUMER-COMPLEMENTO.md` §6 (B4.2, B4.3, B4.13, B4.14), §7 (B5.1, B5.2), §9 (B7.2 purge), §10, §12.6 (L01-L11, H01-H07), `B-EXECUTION-CONTRACTS.md`,
`RPC-COMPLEMENTO-CONTRATUAL.md`, `DELTA-ISOLAMENTO-2026-11-28.md` (conector sem modelo; ack por último; claim → prepare → diário → send → recibo → confirm; G5-grupo
aceito, G5-root universal aberto), `DECISOES-GLAUCO-2026-11-27.md` (D0 só P0/P1 bloqueia; D2 janela; D4 texto).

## Padrão e camadas

Um único orquestrador, `LicencasConnector`, sem regra de negócio: compõe as peças já entregues e decide **quando** chamá-las.

| Camada | Peça (existente) | Papel no ciclo |
|---|---|---|
| Transporte A1 | `DurableBridge` (U3) | `health`, `claim`, `receipt` (sonda H6) |
| Fachada | `LicencasClient` (A2-client) | só via U7/U8 |
| Diário | `LicencasJournal` (U4) | `purge` diário; U7/U8 gravam |
| Entrada | `LicencasInbound` (U7) | `process_lease`, `resume_captured` |
| Cobrança | `LicencasDelivery` (U8) | `reconcile`, `deliver_one(evidence=…)` |
| **Ciclo** | `LicencasConnector` (U9, novo) | saúde → reconciliação → entrada → retomada → cobrança; recuo; parada |

Relógio, `sleep` e jitter são injetados; o módulo não abre arquivo, não lê ambiente nem segredo, não cria tarefa própria (`run(stop)` é uma corrotina que o dono —
U10/serviço — executa; uma tarefa por processo é decisão dele) e não fecha cliente nem bridge (o dono fecha, depois de `run` voltar).

## Interface (§10, estendida com o que a U8/U7 já exigem)

```python
class ScopeEvidence(Protocol):           # evidência EXPLÍCITA e confiável; sem valor padrão, nenhuma inferência
    async def legacy_route_disabled(self) -> bool: ...   # H4  (sonda POST /edit ... 403 legacy_route_disabled_for_durable_group)
    async def account_proven(self) -> bool: ...           # H5  (vínculo de conta conferido pelo dono; account_bound NÃO prova)
    async def prefix_free(self) -> bool: ...              # H7  (bridge iniciada em modo sem prefixo)

class ConnectorState(enum.Enum): OPEN; CLOSED
@dataclass(frozen=True, slots=True) class PassReport: state; close_code; entered; resumed; charged; reconcile
class LicencasConnector:
    def __init__(self, *, client, config, bridge, journal, evidence, clock, jitter, sleep=asyncio.sleep) -> None
    async def run_pass(self, stop: asyncio.Event) -> PassReport
    async def run(self, stop: asyncio.Event) -> None
```

`LicencasConnector` constrói `LicencasInbound` e `LicencasDelivery` sobre os mesmos `client/config/bridge/journal`; o construtor de `LicencasDelivery` (U8) já recusa
escopo divergente (grupo/conta) antes de qualquer entrega ou reconciliação, e o conector herda essa recusa (`ValueError`).

## Ordem, intervalos e recuo (B4.2/B4.3)

1. **Saúde** H1-H3 a cada passada (`bridge.health()`); H4/H6/H7 na partida, a cada 300 s e depois de qualquer falha. Falha → `closed` com um código (B5.2).
2. **Reconciliação** (`delivery.reconcile()`), sempre antes de entrada e cobrança; `BRIDGE_UNAVAILABLE` ⇒ **nenhuma cobrança nova nesta passada** (contrato tipado U8→U9).
3. **Entrada**: `claim(limit=5)` até vir vazio ou 10 chamadas; leases em sequência; parada conferida entre leases.
4. **Retomada**: na partida e a cada 60 s; `skip` = envelopes tratados na etapa 3.
5. **Cobrança**: a cada 30 s; até 10 por passada; saúde relida antes de cada `deliver_one` (U8 exige leitura ≤ 5 s); evidência H5 pedida ao dono a cada tentativa.

Intervalo base 2 s. Janela fechada pelo banco: próxima cobrança em `min(next_window_at, agora + 300 s)`. Recuo da fachada (`BLOCKED` `facade_*`): 5 s dobrando até 300 s com
0-20% de jitter, sem claim no A1 durante o recuo; sucesso zera. Recuo da bridge (`closed`): 2 s dobrando até 60 s. Exceção inesperada numa passada: registra só o nome do
tipo, recua como falha de bridge e a corrotina continua; só `CancelledError` sai.

## Defaults fail-closed e limites contratuais

| Ponto | Decisão | Motivo |
|---|---|---|
| H5 (conta provada) | só vem de `ScopeEvidence.account_proven()`; sem ela a cobrança fica `BLOCKED(account_unproven)` e **zero `claimDue`**; entrada e respostas continuam (D27) | `account_bound` do `/health` não prova a conta; a via (b) do B5.1 (envelope que passou no E2) não é exposta pela U7 (`Settlement.SETTLED` também cobre tombstones anteriores ao E2), então não é inferida |
| H4 / H7 | `ScopeEvidence` obrigatório (sem padrão): `False` ou exceção ⇒ `closed` (`scope_group` / `prefix_mode`) | `DurableBridge` não tem rota `/edit` e a U3 não se altera; a sonda real é da U10/dono |
| H2 `enabled` | a U3 já recusa `durable.enabled == False` no parser (`BridgeError` `REFUSED`/`durable_disabled`); o ciclo mapeia para `durable_degraded` | B5.1 exige `enabled`; `DurableHealth.blocking_reason` não o confere, o parser sim |
| H6 | `GET receipt` da tentativa de sonda deve dar 404 `unknown_attempt` (`bridge.receipt` → `None`); resposta com recibo ⇒ `contract_mismatch`; as 19 chaves de `durable` são conferidas pelo parser da U3 (`MALFORMED` ⇒ `contract_mismatch`) | B5.1 H6 |
| Escopo do envelope | `BridgeError` `SCOPE` de `claim` (a bridge real já recusa envelope de outro grupo/conta) **e** `Settlement.CLOSE_INTEGRATION` da U7 ⇒ `closed` `scope_drift`, sem ack nem tombstone | E2; dois caminhos testados |
| Causa de `TRANSIENT` da U7 | indistinguível (fachada vs. ack vencido): encerra a etapa de entrada da passada; recuo = próximo intervalo base | P2 documentado abaixo |

Nada vai ao grupo: o módulo não chama `send` nem tem texto; erro, saúde e progresso só em log (evento, código fixo, contagem; nunca texto, JID, telefone, token, `job_id`,
`attempt_id` nem `repr` de DTO).

## Rollback e risco

Rollback = não executar `run` (serviço parado) e/ou revogar policy/capability/epoch (§14); nada do spool, diário ou ledger é apagado; a barreira do grupo (U1) independe do ciclo.
Risco principal: um `ScopeEvidence` que devolva `True` sem validar (fail-closed só para o que o ciclo recebe), e a sonda H4/H5/H7 real (U10) ainda inexistente.

## Mapa requisito → teste (`tests/gateway/test_licencas_connector.py`)

| Requisito | Teste |
|---|---|
| L09 ordem saúde → reconciliação → entrada → retomada → cobrança (espião de ordem) | `test_l09_pass_order_is_health_reconcile_entry_resume_charge` |
| H01 cada falha de H1-H3/H6 fecha com o código certo, zero claim/fachada/envio, uma linha por transição | `test_h01_health_failures_close_with_their_code_and_touch_nothing` |
| H1-H3 `enabled=False` | `test_h01_durable_disabled_closes_as_durable_degraded` |
| H02 H4 falha ⇒ `scope_group`; H07 H7 falha ⇒ `prefix_mode`; sonda que lança ⇒ fechado | `test_h02_h07_scope_and_prefix_probes_close_and_exceptions_fail_closed` |
| H03 sem prova de conta: entrada funciona, cobrança suspensa, zero `claimDue` | `test_h03_unproven_account_keeps_entry_and_blocks_charge_with_zero_claim` |
| H04 prova presente libera a cobrança; a prova vem só do dono, não de `account_bound` | `test_h04_proven_account_charges_and_account_bound_alone_never_proves` |
| H05 sondas refeitas ao voltar de `closed` e a cada 300 s | `test_h05_probes_rerun_after_closed_and_every_300s` |
| H06 `closed` não faz nada além de saúde: sem claim, fachada, `/send` nem grupo | `test_h06_closed_makes_no_claim_facade_or_send` |
| H6 sonda de contrato: recibo existente ⇒ `contract_mismatch` | `test_h6_contract_probe_receipt_found_closes_as_contract_mismatch` |
| Reconciliação com bridge fora ⇒ zero cobrança nova (U8→U9) | `test_reconcile_bridge_unavailable_blocks_new_charge_this_pass` |
| Reconciliação encerra entradas antes de cobrar | `test_reconcile_settles_before_entry_and_charge` |
| Entrada: limit 5, até vazio ou 10 chamadas, ordem devolvida | `test_entry_claims_five_until_empty_or_ten_calls_in_returned_order` |
| E2 divergência de escopo fecha `scope_drift` sem ack (bridge e U7) | `test_entry_scope_drift_closes_without_ack`, `test_entry_inbound_close_integration_closes_the_cycle_without_ack` |
| L11 parada entre leases e entre cobranças | `test_l11_stop_between_leases_and_between_charges` |
| Retomada na partida e a cada 60 s, com `skip` dos tratados | `test_resume_runs_at_start_then_every_60s_skipping_handled` |
| Cobrança a cada 30 s; sem bypass de janela (local e banco) | `test_charge_every_30s_and_window_closed_makes_zero_claim`, `test_bank_window_closed_sleeps_until_min_next_window_or_300` |
| L10 recuo da fachada 5/10/20…300 com jitter, sem claim, sucesso zera | `test_l10_facade_backoff_doubles_to_300_blocks_claims_and_resets` |
| Recuo da bridge 2…60; dentro do recuo a bridge não é tocada | `test_bridge_backoff_doubles_to_60`, `test_closed_cycle_inside_the_bridge_backoff_does_not_touch_the_bridge` |
| L08 exceção inesperada: continua, recua, log só com código | `test_l08_unexpected_error_keeps_running_with_backoff_and_code_only_log` |
| L05 parada com passada ociosa; cancelamento propaga e preserva o diário | `test_l05_stop_ends_idle_run_quickly`, `test_cancel_propagates_and_preserves_the_journal` |
| Purge na partida e a cada 24 h | `test_purge_at_start_and_daily` |
| Ordem durável ponta a ponta (persist → send → recibo → confirm) com peças reais | `test_end_to_end_one_charge_through_the_cycle_with_real_pieces` |
| Construtor: escopo divergente recusado; evidência/jitter/relógio obrigatórios; relógio ingênuo recusado | `test_s_constructor_*` |
| D28 logs sem sentinelas | `test_d28_logs_carry_only_event_code_and_counts` |
| Estático: sem E/S, ambiente, `print`, rede, `/messages`, `getattr`; só os imports permitidos; nada redefinido | `test_s_*` |

## Dívida / limites (P2/P3, sem rodada extra)

* **P2 — H4/H7 reais:** `DurableBridge` não expõe `/edit` nem o modo de prefixo; a evidência é injetada (`ScopeEvidence`). A implementação real é da U10/dono e continua gate.
* **P2 — H5 via (b):** o envelope que passou no E2 não é exposto pela U7; só a via (a) (o dono prova a conta). Sem ela, a cobrança fica suspensa (fail-closed).
* **P2 — causa de `TRANSIENT`:** U7 não separa falha de fachada de ack vencido; o recuo de fachada só reage ao `BLOCKED facade_*` da U8 (a status HTTP 401/403 exata não chega: `DeliveryResult.reason` traz só a ação).
* **P3 — `run` não é tarefa:** `start/stop`, `_background_tasks` e fechamento de cliente/bridge pertencem ao processo dedicado (U10); aqui só `run(stop)`.
* Backend B2, principals/policy, A1 real, manifesto e prova continuam gates de ativação; um `FakeA1`/fachada sintética não prova produção. G5-grupo/admin aceito; G5-root universal continua aberto.
* Os quatro P2 da U8 (`attempt_conflict` na reconciliação, janela antes do prepare, cutoff do lease, orçamento de polling) permanecem abertos e não são tratados aqui.

## Comandos (venv `/home/clawd/.local/share/hermes-agent/venv`, `HOME=/home/clawd`, `HERMES_HOME` temporário)

```bash
pytest -o addopts= -q -p no:xdist -p no:cacheprovider tests/gateway/test_licencas_connector.py
pytest -o addopts= -q -p no:xdist -p no:cacheprovider tests/gateway/test_licencas_{connector,delivery,inbound,messages,reply_parser,journal,bridge,client,connector_config}.py tests/gateway/test_whatsapp_group_gating.py
ruff check gateway/licencas_connector.py tests/gateway/test_licencas_connector.py
ruff format --check gateway/licencas_connector.py tests/gateway/test_licencas_connector.py
git diff --check; git status --short
```

## Evidência

Diretório: `/home/clawd/licencas-hermes-evidence/u9/`. Executor: Claude Code Sonnet; sem Codex PASS (o gate canônico é da Nina).

* **RED** (`red-1-import.txt`): `tests/gateway/test_licencas_connector.py` escrito antes do módulo; coleta falha com `ModuleNotFoundError: gateway.licencas_connector`
  (recurso ausente). Dois testes do primeiro GREEN falharam por expectativa errada do teste (a sonda H6 vem antes do `claimDue`; depois de cobrar o laço consulta até a fila
  vazia) e foram corrigidos no teste, não no módulo.
* **GREEN focal** (`green-focal.txt`): 40 passed. **Regressão** (`green-regression.txt`): `test_licencas_{connector,delivery,inbound,messages,reply_parser,journal,bridge,client,
  connector_config}.py` + `test_whatsapp_group_gating.py` = **2079 passed in 58.02s** (sem xdist, sem cache; `HOME=/home/clawd`, `HERMES_HOME` temporário).
* **Ruff** check e format check limpos; `git diff --check` limpo; `git status --short`: só os três arquivos novos (sem arquivo U2-U8 tocado).
* **Mutações** (`mutations.txt`, `mutations-round2.txt`; módulo restaurado, sha256 conferido): 26 mutações reais, todas mortas pela suíte — reconciliação indisponível ainda cobrando,
  prova de conta ignorada, sondas puladas/nunca refeitas, recuo da fachada e da bridge ignorados, `limit` 10, 3 chamadas de claim, sem parada entre leases/cobranças, divergência de
  escopo ignorada (bridge e U7), saúde não relida por cobrança, janela sem teto de 300 s, intervalo de cobrança 0, retomada a cada passada, purge sem intervalo, erro de passada
  derrubando `run`, log com dado extra, sonda H6 ignorada, H4 ignorado, código de `enabled` errado, jitter removido, recuo da bridge sem reset. Duas sobreviveram na primeira rodada
  (recuo da bridge e ramo `CLOSE_INTEGRATION`); os testes que faltavam foram escritos e as duas morreram.
* **Sweep9** (`sweep9.txt`): sem `Any`, `type: ignore`, `noqa`, `print`, TODO/FIXME, código comentado, `getattr`/`open`/ambiente/rede no módulo; dois `except Exception`, ambos
  com motivo técnico (a evidência do dono é código externo: exceção = não provado; e a corrotina não pode morrer por erro de passada) e sempre com log só do nome do tipo e recuo,
  nunca silenciosos. Os achados de `noqa`/`TODO`/`getattr` nos testes são a lista do teste estático de higiene e o roteamento por rota da fixture (`getattr(FakeA1, rota)`).
* Interpretação registrada: o laço de cobrança segue até a fila vazia (até 10); uma passada que encontre fila vazia faz também uma consulta `claimDue` vazia. Ao completar dez tentativas, não consulta a décima primeira.

## Fechamento Nina — revisão canônica e débitos aceitos

Executor: Claude Code. Auditor: Codex CLI via `/codex:review --wait --scope working-tree` dentro do Claude Code, sessão `babb1b62-cc3b-420f-b036-0b791d236af6`, processo `proc_60e622dd7eaf`. Alvo literal: `working tree diff`. Resultado literal: "Full charging batches bypass the intended interval, façade retries miss their initial backoff deadlines, and unexpected pass failures can leave stale scope probes in effect."

Nenhum P0/P1 reportado; três P2 abaixo. Revisão aceita com débitos pela política vigente, não ausência de achados. Nenhuma correção nem rodada extra por P2/P3.

| Achado/localização | Risco | Dono | Critério de resolução |
|---|---|---|---|
| P2 — `licencas_connector.py:369–376`, lote com dez `HANDLED` não atualiza `_next_charge_at` | Backlog sustentado inicia novo lote após 2 s, não 30 s | U9 | Teste com dois lotes cheios: nenhuma nova cobrança antes dos 30 s; deadline atualizado também ao esgotar limite |
| P2 — `licencas_connector.py:378–384`, falha `facade_*` estabelece backoff e deadline de cobrança de 30 s | Recuos de 5/10/20 s viram espera mínima de 30 s, atrasando recuperação | U9 | Teste prova retry nos prazos reais de backoff, incluindo jitter, sem espera adicional de 30 s |
| P2 — `licencas_connector.py:407–409`, exceção inesperada preserva `_probed_at` | Retomada pode usar sondas H4/H6/H7 antigas por até 5 min após erro | U9 | Teste injeta erro após sondas, exige novas sondas antes do próximo claim/envio |

Nina leu módulo e BDD, confirmou somente os três arquivos previstos e reexecutou independentemente como clawd, no venv canônico com HERMES_HOME temporário: `40 passed in 2.72s`. Ruff check, Ruff format check e diffcheck verdes. Regressão do executor: `2079 passed in 58.02s`; não é prova global ou de produção.

Decisão: publicar U9 e seguir U10 somente no escopo de artefatos/testes locais. Sem ativação, instalação de serviço, produção, mensagem real ou replay. BackendB2, principals/policy, A1 real, manifesto e prova permanecem gates.
