# Licenças: Hermes as the manager of the group

Status: implemented on `feat/licencas-hermes-gestor`. Replaces the isolated
connector (`gateway/licencas_connector*.py`) for a group that leaves the
durable transport. Design: `DESENHO-HERMES-GESTOR-2026-11-30.md` in the pilot
context directory.

## Pieces

- `gateway/licencas_gestor.py`: the Portal client, configuration and credentials
  are the connector's (`/etc/hermes-licencas/connector.json` and
  `credentials/`). Three services:
  - `registrar`: `ingest_envelope` + `record_reply` for the reply a participant
    just sent. The model supplies the summary, the status and the return date;
    who answered, which message and which charge come from the transport and
    from the journal.
  - `consultar`: the queue summary.
  - `cobrar`: `claim_due` → `prepare_intent` → plain `POST /send` →
    `confirm_receipt`, with no model. Run by
    `python -m gateway.licencas_gestor cobrar` (a systemd timer).
- `tools/licencas_tool.py`: toolset `licencas` (`licencas_registrar`,
  `licencas_consultar`, `licencas_cobrancas_abertas`). Every call checks that the
  session is the configured group.
- Journal `<HERMES_HOME>/licencas-gestor/<scope>/cobrancas.json`, one per group
  and account: which message was sent for which charge, and receipts still to be
  confirmed. The Portal stays the source of truth.

## Rules the code enforces

- One recorded reply per charge (the Portal marks the correlation stale after
  the first). The group rules tell the model to gather status and return date
  before recording.
- A message points to at most one charge: the one it quotes or whose code it
  carries. Quoting a message the agent sent, or quoting nothing, continues that
  person's conversation: the charge the same person last quoted in the past
  24 h, if still unanswered. Quoting anything else goes to the Portal as it
  came; if it is not a charge, nothing is recorded.
- There is no guessing. With no quote, no code and no conversation the tool
  refuses; the model may then look at `licencas_cobrancas_abertas` and name the
  charge by its code. That code cannot contradict the message or the
  conversation, nor name a charge sent after the message.
- Statuses the tool can set never close a follow-up. Concluding, dismissing and
  changing validity happen in the Portal.
- A charge is never resent. A send whose outcome is unknown is recorded as
  `delivery_unknown`; a receipt the Portal could not take yet stays pending and
  is retried on the next run.
- Nothing is claimed while the window is closed, the bridge is disconnected,
  the group is still on the durable transport or under the connector guard, the
  bridge cannot hear the group (not in bot mode, or the group is not in
  `WHATSAPP_GROUP_ALLOWED_CHATS`), or its account cannot see the group.
- A message records one charge. When later messages of the same person point to
  another unanswered charge (they may have reached the model as one turn),
  nothing is recorded and the person is asked to answer one charge at a time.
- A code supplied by the model only counts when neither the message nor the
  person's conversation points to a charge.

## Turning it on for a group

1. Stop `hermes-licencas-connector.service` (same principal and policy).
2. Remove the group from `WHATSAPP_DURABLE_GROUP_IDS` and release it from the
   connector guard: remove `<HERMES_HOME>/licencas/` (manifest and adoption
   marker) and, if the base `config.yaml` has a `licencas_followup` section
   naming the group, remove that too (the guard protects that JID even
   without a manifest and with `enabled: false`). Until all of this is gone
   the agent never sees the group's messages and `cobrar` answers
   `grupo_sob_guarda`. Check after the restart that `cobrar` no longer does.
3. `WHATSAPP_GROUP_ALLOWED_CHATS=<group jid>` in the gateway environment, so
   that participants other than `WHATSAPP_ALLOWED_USERS` are heard in that
   group. DMs are unaffected.
4. `whatsapp:` in `config.yaml`: `group_policy: allowlist`, `group_allow_from`,
   `channel_prompts` with the group rules, `channel_toolsets: [licencas, memory]`,
   and the slash-command gate (`group_allow_admin_from`,
   `group_user_allowed_commands: []`). See `docs/plans/whatsapp-group-rules.md`.
5. Restart the gateway; enable the timer.

## Known limits

- A first reply that does not quote the charge costs one more tool call (the
  model picks the charge from the open list) or a request to quote it.
- A reply to a charge whose receipt the Portal has not confirmed yet is
  deferred until the next timer run confirms it.
- The conversation memory used for attribution lives in the gateway process and
  is lost on restart.
- A `delivery_unknown` charge needs an operator: the Portal never resends it.
- A message that arrives while the gateway is down is not replayed.
- `cobrar` does not prove which account the bridge is logged in as.
- With streaming or voice replies enabled for the group, `[SILENT]` is not
  fully suppressed. Both are off in the pilot.
- `WHATSAPP_GROUP_ALLOWED_CHATS` is environment-only.
