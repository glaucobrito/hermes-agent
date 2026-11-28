# Licenças — isolamento do conector: U4 (diário técnico durável)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 REQ-R2 -->

Fonte: `DELTA-ISOLAMENTO-2026-11-28.md` (U4 e fronteira G5), `A2-CONSUMER-COMPLEMENTO.md` §9 (B7.1–B7.3), §10
(`LicencasJournal`) e §12.3 (J01–J08), `B-EXECUTION-CONTRACTS.md` §4 (jobs, fence, intent, recibo) e
`RPC-COMPLEMENTO-CONTRATUAL.md`. Baseline: `f525c7f3a` (U3). Esta unidade entrega **somente** o diário local:
não implementa delivery (U8), parser (U5), textos (U6), entrada (U7), ciclo (U9) nem serviço (U10); não cria
consumidor, não ativa nada, não toca produção, rede, credencial nem mensagem.

**Decisão do owner lida (28/11/2026):** “Isolamento do grupo com administrativo mantido”. G5-root fica resolvido por
**aceitação do limite**, não por isolamento universal: root/agente administrativo continua podendo ler estes
arquivos e substituir código. Isto não autoriza credenciais e não fecha os demais gates de produção (backend B2
remoto, principals/policies, adoção A1/manifesto, revisão e prova ponta a ponta; sábado D2 sem envio).

## Arquivos (exatamente três, todos novos)

| Arquivo | Papel |
|---|---|
| `gateway/licencas_journal.py` | `LicencasJournal`, `DeliveryAttempt`, `TombstoneReason`, `JournalError`, `JournalConflictError` |
| `tests/gateway/test_licencas_journal.py` | 221 testes contra arquivos, processos e `flock` reais |
| `docs/plans/licencas-connector-journal-bdd.md` | Este documento |

Nenhum arquivo existente foi alterado. Validação reusa o cliente (`lc._fields`, `_text`, `_integer`, `_instant`,
`_member`, `_parse_enum`, `_strict_loads`, `_HEX64`, `_UUID`, `_UTC_MICROS`, `MAX_SAFE_INTEGER`); nenhuma regra foi copiada.

## Superfície

```text
LicencasJournal(root: Path)                       # raiz injetada (state_dir U2/U10); nunca HERMES_HOME
  has_tombstone(envelope_id) -> bool
  write_tombstone(envelope_id, reason, *, delivery_count, recorded_at) -> None
  record_attempt(attempt) -> None                 # ANTES do /send (chamador: U8)
  pending_attempts() -> tuple[DeliveryAttempt, ...]       # só state == "pending"
  reconcile_attempts() -> tuple[DeliveryAttempt, ...]     # ACRÉSCIMO ao §10: só needs_reconcile
  mark_needs_reconcile(attempt_id) -> None
  clear_attempt(attempt_id) -> None               # só depois de confirmação/recusa (chamador: U8)
  purge(*, now: datetime) -> int                  # nº de tombstones removidos
```

`reconcile_attempts` é o único acréscimo ao §10. Sem ele, J05 (“não volta como pendente comum”) deixaria
`needs_reconcile` inalcançável depois do reinício, e o fim do diário (levar ao banco o recibo que o A1 já tem)
não seria possível.

## Decisões concretas (sem inventar negócio)

| Tema | Decisão | Motivo |
|---|---|---|
| Raiz | `Path` absoluto, sem `..`, existente, `0700`, dono = UID atual. Nunca criada. Caminho percorrido de `/` com `O_NOFOLLOW`: symlink em **qualquer** componente é recusado. Dono/modo só se exigem da raiz e dos subdiretórios (ancestrais do sistema são do root). | B7.1; “não seguir links antes de validar” |
| Subdiretórios | `tombstones/` e `attempts/` criados `0700` na partida se ausentes; existentes são validados (`O_NOFOLLOW`, dono, modo exato). Revalidados **a cada operação** (troca por symlink depois da partida é recusada). | B7.1 |
| Arquivos | `0600` exato, regular, 1 link, UID atual, ≤ 4096 bytes; abertos com `O_NOFOLLOW|O_NONBLOCK` e conferidos no descritor (FIFO não bloqueia). | integridade |
| Nomes | só `<hash64>.json` / `<uuid>.json` e temporários `.tmp-<hex>`. Qualquer outro nome → `entry_unexpected` (falha fechada). | “arquivos inválidos não viram lista vazia” |
| Escrita | temporário no mesmo diretório → `fsync` arquivo → `rename` → `fsync` diretório. Falha antes do `rename`: destino intacto, temporário removido. Falha no `fsync` do diretório: levanta; o arquivo pode existir; a repetição idêntica converge e sincroniza de novo. | B7.1 |
| Regravação | **Idêntica** (mesmos campos): idempotente, não regrava, mas sincroniza o diretório antes de dizer sucesso. **Diferente** (qualquer campo, inclusive `delivery_count`/`recorded_at`): `JournalConflictError`, registro original preservado. Tombstone é write-once; o chamador deve consultar `has_tombstone` antes (U7), nunca regravar. | falhar fechado em conflito |
| Rebaixar | `record_attempt(pending)` sobre `needs_reconcile` é conflito. `needs_reconcile` nunca reabre reenvio. | “pending/needs_reconcile não criam reenvio automático” |
| Remoção | `clear_attempt`: ausente é idempotente (ainda faz `fsync` do diretório); arquivo inválido **não** é apagado (levanta). Sucesso só depois do `fsync` do diretório. | durabilidade |
| Concorrência | `flock` não bloqueante no diretório durante cada mutação: ocupado → `busy` (sem espera infinita). Serializa instâncias do mesmo host; **não** é eleição de instância única nem processo global (U9/U10). Leituras não travam (o `rename` é atômico). | “segunda instância não é resolvida com processo global inventado” |
| Datas | `recorded_at`, `send_before`, `prepared_at`: UTC com `Z` e 6 casas (`_UTC_MICROS`, a mesma forma do `send_before` do RPC); calendário real. `purge(now)` exige `datetime` com fuso. | B7 / contrato B2 |
| Retenção | tombstone com `recorded_at < now − 45 d` sai (exatamente 45 d fica). Tentativas **nunca** saem por idade (nem `pending` nem `needs_reconcile`). | B7.2, mission |
| Limpeza | `purge` valida **tudo** antes de apagar; só remove tombstones vencidos e temporários órfãos (`.tmp-*`, só dentro de `tombstones/` e `attempts/`), e sincroniza os dois diretórios. Nunca apaga diretórios nem arquivos fora do escopo. | “nunca apagar diretórios do usuário” |
| Partida | o construtor lê e valida todas as entradas; qualquer arquivo inválido impede a partida (J08, estendido a tombstones). | J08 |
| Erros/logs | `JournalError(reason, field)`; mensagem só com código fixo e nome técnico do campo; `from None`; `repr(LicencasJournal())` sem estado. Único log: `event=temp_cleanup_failed`, sem dado. | “não expõem payload” |

## Requisito → cenário → teste → código

Testes em `tests/gateway/test_licencas_journal.py`; código em `gateway/licencas_journal.py`.

| # | Requisito (fonte) | Cenário | Teste | Código |
|---|---|---|---|---|
| R1 | Import sem E/S; sem HERMES_HOME (DELTA; missão) | importar abre nada além de código; AST sem `environ`/`HERMES_HOME`/rede | `test_import_performs_no_io_*`, `test_module_has_no_profile_*`, `test_journal_never_reads_hermes_home_*` | módulo todo |
| R2 | Raiz/subdirs recusados (J06, B7.1) | symlink na raiz/ancestral/subdir, modo errado, arquivo, dono alheio, relativa, `..`, ausente; troca depois da partida | `test_constructor_refuses_*`, `test_*_replaced_by_symlink_after_start_*` | `_open_root`, `_open_subdir`, `_check_directory`, `LicencasJournal.__init__` |
| R3 | Tombstone com 5 chaves (J01, B7.2) | arquivo `0600` em dir `0700`; só schema/envelope/reason/recorded_at/delivery_count; enum de 7 | `test_write_tombstone_persists_exactly_*`, `test_reason_enum_*`, `test_tombstone_file_has_no_forbidden_content` | `_tombstone_bytes`, `TombstoneReason` |
| R4 | Reinício lê só arquivos (J03) | nova instância enxerga tombstone/tentativa | `test_has_tombstone_is_false_when_absent_and_true_after_restart`, `test_pending_attempt_survives_restart_*` | `_tombstone_at`, `_load_attempts` |
| R5 | Falha de fsync/escrita/rename (J02) | exceção; sem tombstone; sem temporário; estado anterior preservado | `test_file_fsync_failure_*`, `test_write_failure_*`, `test_publish_failure_*`, `test_failed_replace_keeps_*`, `test_directory_fsync_failure_*`, `test_clear_is_durable_*`, `test_purge_directory_fsync_failure_*` | `_write_atomic`, `_fsync`, `_cleanup_temp` |
| R6 | Crash real (processo filho morre via `os._exit`) | morre no fsync/rename/fsync de diretório; nova instância vê arquivo inteiro ou ausente; original preservado | `test_real_process_crash_*` | `_write_atomic` |
| R7 | Tentativa ida e volta (J04, B7.3) | `record → pending → clear`; 8 chaves; sem texto/token/destino | `test_record_pending_clear_roundtrip_*`, `test_attempt_file_has_no_*` | `_attempt_bytes`, `record_attempt`, `clear_attempt` |
| R8 | `needs_reconcile` (J05) | entrada permanece, sai de `pending`, volta só em `reconcile_attempts`; idempotente; inexistente = `not_found`; sem rebaixar | `test_mark_needs_reconcile_*`, `test_record_cannot_downgrade_*` | `mark_needs_reconcile` |
| R9 | Idempotente vs conflito | idêntico não regrava; qualquer campo diferente → `JournalConflictError`, original intacto | `test_rewriting_an_identical_*`, `test_conflicting_*`, `test_identical_record_is_idempotent_*` | `write_tombstone`, `record_attempt` |
| R10 | DTO/JSON estritos | bool/float/0/2^53, UUID/hash/data fora da forma, enum cru, campos extras/faltando, chave duplicada, NaN, BOM, lixo final, schema, id ≠ nome | `test_write_tombstone_rejects_*`, `test_record_rejects_*`, `test_invalid_tombstone_file_*`, `test_corrupt_attempt_*` | `_tombstone_record`, `_attempt_fields`, `_parse_*` |
| R11 | Arquivo inválido ≠ ausente (J08) | corrompido, modo errado, symlink (também pendente), FIFO, diretório, link físico, nome inesperado, > 4096 B: levanta; partida falha; conteúdo preservado | `test_corrupt_attempt_fails_closed_*`, `test_tombstone_*_refused*`, `test_attempt_symlink_fifo_*`, `test_unexpected_entry_*` | `_read_entry`, `_entry_names` |
| R12 | Purge e retenção (J07) | 44 d fica, 46 d sai, 45 d exato fica, +1 µs sai; tentativas nunca; valida antes de apagar; temporário órfão sai, symlink temporário recusado, arquivo alheio na raiz intacto | `test_purge_*` | `purge` |
| R13 | Concorrência sem sobrescrita silenciosa | duas instâncias, mesma tentativa → um arquivo; tentativas conflitantes → um vence, outro `conflict`; lock ocupado → `busy` | `test_two_instances_*`, `test_mutation_while_another_holder_*` | `_lock` |
| R14 | Nada vaza | erro/log/repr sem conteúdo, caminho, ids | `test_errors_logs_and_reprs_*`, `test_error_message_has_only_*` | `JournalError` |

## Limites explícitos

- **Aceitação do limite G5-root:** estado e código continuam legíveis/substituíveis por root e por agente administrativo
  do mesmo UID. Permissões `0700/0600` protegem de outros UIDs, não do administrativo. Não é PASS universal.
- **Não há ownership alheio testado de verdade:** sem root não existe `chown` para outro UID. O teste troca só o UID
  esperado (`journal._euid`) com arquivos reais; o comportamento “dono ≠ esperado → recusa” é verificado assim, não por `chown`.
- **`fsync` falhando é injetado** (`journal._SYSCALLS`): o kernel não deixa falhar `fsync`/`rename` sob demanda. Crash
  real é provado com processo filho que sai por `os._exit` no ponto exato; **não** há teste de queda de energia nem de
  reordenação de disco/NFS. Sistema de arquivos sem `fsync` honesto invalida a garantia.
- **`flock`** vale entre instâncias do mesmo host/FS local e entre descrições de arquivo; não protege contra escritor que não o
  honre (inclusive outro programa do mesmo UID) nem substitui a instância única de U9/U10. O `rename` não é
  “sem sobrescrever” no kernel; o “não sobrescrever conflito” é do `flock` + leitura antes do `rename`.
- Falha de `fsync` do diretório depois do `rename`/`unlink` levanta, mas o efeito pode já estar visível: o chamador não
  deve tratar como sucesso (não dar ack / não considerar limpo) e deve repetir (idempotente).
- Datas exigem `AAAA-MM-DDTHH:MM:SS.ffffffZ` (6 casas). Quem grava (U7/U8) precisa formatar assim; instantes com offset ou sem microssegundos são recusados.
- `delivery_count ≥ 1` e `fence ≥ 1` (mesmo mínimo da U3). Nada aqui prova entrega, recibo, ack nem ciclo real; este módulo
  não fala com o A1 nem com o RPC.

## Correção P1 da revisão (recuperação precisa provar durabilidade)

- **P1-A (`__init__`)**: subdiretório já existente após init interrompida por EIO no `fsync` da raiz não prova o vínculo do nome.
  A partida agora sempre faz `fsync` da raiz depois de abrir/criar `tombstones` e `attempts`; EIO persistente nega o diário.
  Testes: `test_recovery_after_root_fsync_failure_syncs_the_root_before_reporting_success`,
  `test_persistent_root_fsync_failure_denies_the_journal_even_when_subdirs_exist`.
- **P1-B (`has_tombstone`)**: tombstone visível após `rename` + EIO no `fsync` do diretório não é evidência de ack (B7.2).
  `has_tombstone` só devolve `True` depois de `fsync` do diretório `tombstones`; EIO sobe como `write_failed` (nunca `True`, o registro
  não é apagado). Ausente continua `False` sem `fsync`. Testes: `test_has_tombstone_after_directory_fsync_failure_syncs_before_answering_true`,
  `test_has_tombstone_never_answers_true_while_the_directory_fsync_keeps_failing`, `test_has_tombstone_absent_needs_no_directory_sync`.
- Efeito colateral nos testes de crash real: o script filho agora constrói o diário antes de injetar a falha (senão morria na partida, vazio).
- **Dívida P2 (não corrigida nesta rodada)**: `_entry_names` não valida a confiança de `.tmp-*`; um symlink temporário é aceito na partida e em
  `pending_attempts`, e só `purge` o recusa (não lê o alvo nem sai do diretório).
- Limite: prova por injeção de EIO e `fsync` rastreado em arquivos reais; não há teste de queda de energia.

## Comandos reais

```bash
cd /home/clawd/worktrees/hermes-licencas-acompanhamento
HERMES_HOME=$(mktemp -d) /home/clawd/.local/share/hermes-agent/venv/bin/python -m pytest -o addopts= -q \
  tests/gateway/test_licencas_journal.py -p no:cacheprovider
HERMES_HOME=$(mktemp -d) /home/clawd/.local/share/hermes-agent/venv/bin/python -m pytest -o addopts= -q \
  tests/gateway/test_licencas_bridge.py tests/gateway/test_licencas_client.py \
  tests/gateway/test_licencas_connector_config.py tests/gateway/test_whatsapp_group_gating.py \
  tests/gateway/test_licencas_journal.py -p no:cacheprovider
/home/clawd/.local/share/hermes-agent/venv/bin/ruff check gateway/licencas_journal.py tests/gateway/test_licencas_journal.py
git diff --check
/home/clawd/licencas-hermes-evidence/u4/sweep9.sh      # sweep dos 9 vetores
```

Evidências: `/home/clawd/licencas-hermes-evidence/u4/` (`RED.log`, `GREEN*.log`, `mutation.log`, `sweep-*.log`, `ULTIMO-COMANDO.txt`).
