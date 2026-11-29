# U10 — montagem isolada e deployment mínimo de Licenças

## 1. Estado e autorização

- Revisão documental autorizada por Glauco na DM em 29/11/2026: ajustar somente plano e critérios de aceite.
- Classificação: full-architect-spec, via ai-governance-router; ai-architect consultado read-only.
- Base: branch feat/licencas-gateway-a2, HEAD aaff2044c. U1–U9 permanecem intactas.
- Este BDD é o único arquivo alterado nesta rodada. Código, testes executáveis, configuração, credenciais, serviços, produção, envios, commit e push estão fora da autorização atual.
- Revisão hostil documental independente concluída: nenhum P0/P1 identificado no recorte. Confirmou contratos U3/U9, escopo da trava, gate de evidência e compatibilidade dos argumentos de scripts/run_tests.sh por leitura. Não houve execução de testes nem revisão canônica Codex; este parecer não libera implementação/ativação.
- Estado: plano revisado; U10 NÃO implementada, NÃO instalada e NÃO ativada. Testes abaixo são critérios futuros, não resultados. Não há Codex PASS desta revisão.
- Contrato de referência: `/home/clawd/licencas-acompanhamento-context/DELTA-ISOLAMENTO-2026-11-28.md`, especialmente §§Design, Contratos, Sequência, Testes e Release.

## 2. Correção do diagnóstico anterior

O Hermes já possui inicialização, tarefas, sinais e encerramento; a U9 já possui o ciclo de Licenças. Falta ligar essas peças ao processo isolado aprovado. Ausência dessa montagem no consumidor não significa ausência no hospedeiro.

A CLI Hermes despacha subcomandos: seu uso não implica necessariamente inferência. A decisão depende dos imports e efeitos do caminho concreto. Isso não autoriza carregar gateway completo, perfil administrativo, memória ou ferramentas no consumidor.

As travas do gateway, da sessão e do spool já existem, mas não demonstram exclusão de duas cópias do consumidor independente. Falta exclusão simples com escopo correto, não outra fila ou coordenador.

A bridge já conhece conta, modo e prefixo efetivos. Falta fornecer e validar evidência suficiente ao consumidor, não construir outra bridge. O contrato fechado atual de `/health` deve ser preservado.

A auditoria não demonstrou necessidade de uma U9b. Este plano atribui a montagem mínima à U10, complementando sua descrição original de unit + teste de fronteira + BDD. Os arquivos futuros abaixo são proposta explícita de escopo, não autorização de implementação.

## 3. Inventário e reutilização

| Existente | Referência no worktree | Uso na U10 |
|---|---|---|
| Config própria e LoadCredential (U2) | `gateway/licencas_connector_config.py` | Reutilizar loader/validação; não criar config paralela |
| Ciclo, ordem, recuos e cancelamento (U9) | `gateway/licencas_connector.py`, `LicencasConnector.run(stop)` | Uma tarefa do ciclo existente; nenhum scheduler adicional |
| Montagem em testes | `tests/gateway/test_licencas_connector.py`, harness do conector | Referência de composição, não prova de execução isolada |
| Evidência injetável | `gateway/licencas_connector.py`, protocolo `ScopeEvidence` | Implementar adaptação mínima, sem booleans positivos por default |
| Cliente, transporte e diário | `gateway/licencas_client.py`, `licencas_bridge.py`, `licencas_journal.py` | Instanciar módulos reais; sem copiar regras/DTOs |
| Lifecycle e locks Hermes | `gateway/run.py`, `gateway/status.py`, `hermes_cli/gateway.py` | Reutilizar padrão compatível; não importar control plane que carregue perfil/modelo |
| Dono da conexão | `gateway/platforms/whatsapp.py`, `scripts/whatsapp-bridge/bridge.js` | Manter bridge, conta e sessão existentes |
| Spool e binding duráveis | `scripts/whatsapp-bridge/durable-inbox.js` | Ownership permanece na bridge; não expor auth-state ao consumidor |

Pattern: composição explícita de dependências + Adapter para ScopeEvidence. Apresentação recebe somente opções técnicas; aplicação monta e encerra; infraestrutura fornece exclusão/evidência; domínio e autoridade no Portal/banco permanecem intactos.

## 4. Montagem isolada e lifecycle

1. Entrada técnica mínima proposta: `python -m gateway.licencas_connector_main --config CAMINHO_ABSOLUTO`. O módulo ainda não existe; não tratá-lo como interface entregue.
2. Reutilizar `load_connector_config` e seus contratos. `--help` termina offline e sem credenciais; validação nunca imprime conteúdo sensível. Não prometer que `enabled=false` dispensa credenciais: preservar o comportamento real do loader.
3. Config ausente/inválida ou credencial recusada falha fechado. Consumidor disabled não executa o ciclo e não retira manifesto/barreiras.
4. Instanciar cliente, DurableBridge, diário e LicencasConnector reais, com dependências injetáveis para teste. Não iniciar agente/LLM, perfil Hermes, memória, ferramentas genéricas ou listener conversacional.
5. Uma tarefa `run(stop)`. SIGTERM/SIGINT solicitam parada cooperativa por até 20 s; após isso, cancelar e aguardar a tarefa. Fechar recursos em finally e manter a trava durante todo cleanup. `TimeoutStopSec` reserva margem adicional para cancelamento/fechamento.
6. Parada ou crash preserva diário, unknown e tentativa original para reconciliação; não encerra a bridge/gateway nem recria agendamento.

## 5. Exclusão do consumidor

- Trava não bloqueante própria no estado privado, adquirida antes de ciclo/IO externo e mantida até o fim do cleanup.
- Segunda cópia, inclusive lançamento manual, é recusada antes de claim/envio. Falha na aquisição falha fechado.
- Arquivo estável, sem seguir symlink nem remover/recriar o inode durante ownership; liberação pelo fim do processo/descritor.
- Deployment possui um único state_dir canônico. Outro diretório não pode virar rota alternativa para consumidores do mesmo piloto; validar essa premissa antes de ativar.
- Locks do gateway/spool e lock por operação do diário não substituem a trava vitalícia. Não tomar lock da bridge nem parar seu dono para adquirir exclusão.
- Sem novo registry, fila, scheduler ou framework de coordenação.

## 6. Comprovação da conexão — ScopeEvidence

Preservar o protocolo existente: `legacy_route_disabled()`, `account_proven()` e `prefix_free()`, assíncronos. H4/H7 não provados fecham o ciclo; H5 não provado suspende cobrança conforme U9. Erro não vira prova positiva.

H4: adaptação mínima pode sondar `/edit` existente com somente chatId do piloto e exigir exatamente 403 `legacy_route_disabled_for_durable_group`. Nunca fornecer messageId/message ou conteúdo editável; limitar timeout, impedir redirects e proxy ambiental. Antes da implementação, confirmar que a recusa precede qualquer efeito e manter as seis rotas U3 inalteradas.

H5/H7: consumir evidência do dono existente vinculada a endpoint, instância viva, conta, spool/ownership, binding efetivamente durável e modo/prefixo efetivos. Config declarada, argumentos de lançamento, stat ou account_bound isolado não bastam. O teste `durable-inbox.test.mjs` sobre falha de fsync demonstra por que binding provisório não é prova durável.

Não ler conteúdo de spool/auth-state nem dar esse acesso ao UID do consumidor. Preservar `/health` e seu parsing fechado; não acrescentar campos ou rotas implicitamente.

Se a superfície existente não transportar prova suficiente, fechar ANTES do código um contrato mínimo produtor→consumidor na própria U10: campos, origem, vínculo à instância, prazo/frescor, invalidadores e testes negativos. Um registro técnico público mínimo, versionado e atômico pelo dono é alternativa a avaliar, não mecanismo já aprovado. Formato/caminho/transporte ainda não estão decididos.

A fonte deve ser não gravável pelo consumidor/grupo. Parada, substituição, drift, binding não durável e adoção de bridge sem prova equivalente invalidam a comprovação. Sem fonte suficiente, o gate permanece fechado. Não criar autoridade paralela, framework de atestação ou outra ponte.

## 7. Deployment proposto e fronteira

- Unit aponta para programa real numa release root-owned somente leitura fora de /root. Identidade dedicada sem login/sudo/caps; não reutilizar usuário de outro serviço.
- Config própria pública; estado privado; paths configuráveis, sem URLs/IDs de produção embutidos.
- Exigir NoNewPrivileges, ProtectSystem=strict, ProtectHome=yes, UMask=0077, CapabilityBoundingSet vazio, StateDirectory e PrivateTmp. Não PrivateNetwork: bridge em loopback.
- Credenciais exclusivas por LoadCredential (`licencas-capability`, `licencas-hmac-key-b64`), nunca em perfil, Environment/EnvironmentFile, argv ou log. Provisionamento continua fora desta rodada.
- Restart limitado e orçamento de parada documentado. Unit/UID não concede leitura de perfil administrativo ou auth-state.
- G5-grupo com administrativo mantido já foi decidido. UID dedicado NÃO impede root administrativo de ler/substituir código, arquivos e memória. G5-root universal continua gate explícito não reconciliado; não estreitar ferramentas administrativas nem declarar aceite tácito.

## 8. Critérios de aceite futuros — não executados nesta revisão

| Caso | Dado / quando | Resultado obrigatório |
|---|---|---|
| A01 | Config/credenciais sintéticas válidas; iniciar programa real | Peças U2/U3/U4/U9 reais montadas; zero modelo/perfil/ferramenta genérica |
| A02 | Config inválida, disabled ou credencial recusada | Zero negócio/envio; proteção do piloto mantida |
| A03 | Consumidor ativo; iniciar segunda cópia no estado canônico | Recusa antes do ciclo; reinício permitido somente após cleanup |
| A04 | Locks gateway/spool existentes | Não interferir no dono; exclusão própria continua exigida |
| A05 | SIGTERM em repouso e envio pendente | Parada/cancelamento/fechamento comprovados; diário/unknown preservados |
| A06 | Reinício com tentativa incerta | Reconciliar tentativa original; zero reenvio cego/attempt_id novo |
| A07 | H4/H7 falso, erro ou obsoleto; H5 falso isolado | Ciclo fechado nos primeiros; cobrança suspensa no segundo conforme U9 |
| A08 | Fonte ausente, binding provisório, conta/endpoint divergente ou instância substituída | Não aceitar prova; adoção sem evidência equivalente também nega |
| A09 | Evidência íntegra do dono | Verificar valores efetivos e frescor; consumidor/grupo não conseguem forjar fonte |
| A10 | Unit e entrada implementadas | Entrada importa, --help offline, hardening e paths corretos; zero segredo/ID real |
| A11 | Transporte U3 e /health existentes | Contratos e parsing fechado preservados; regressão verde |
| A12 | Consumidor parado, disabled ou rollback | Manifesto/barreiras mantidos; grupo não retorna ao legado; DM/Portal/admin preservados |
| A13 | Ensaio autorizado de permissões com segredo sintético | UID ordinário negado; root administrativo distinguido, sem PASS universal |

Fixtures locais usam dados sintéticos e clientes reais sobre transporte controlado; testar comportamento e ordem, não apenas strings da unit ou mocks. Qualquer ensaio de processo fica em ambiente temporário autorizado, sem WhatsApp/Portal/RPC reais.

## 9. Arquivos futuros e verificação proposta

Escopo mínimo proposto: `gateway/licencas_connector_main.py`, `deployment/systemd/hermes-licencas-connector.service`, `tests/gateway/test_licencas_connector_service.py` e este BDD. Isso explicita a ampliação documental da U10 original de três arquivos, sem unidade nova.

Se indispensável ao contrato de evidência, delimitar antes da implementação mudanças no dono existente (`bridge.js`/`durable-inbox.js` e teste correspondente); `whatsapp.py` só se ownership/invalidação realmente exigir. Não alterar schema U2 ou superfície fechada sem decisão explícita. Sem implementação autorizada por este documento.

Comandos previstos, a partir da worktree e APÓS aprovação/implementação; não executados nesta revisão:

```bash
bash scripts/run_tests.sh tests/gateway/test_licencas_connector_service.py tests/gateway/test_licencas_connector.py tests/gateway/test_licencas_bridge.py
systemd-analyze verify deployment/systemd/hermes-licencas-connector.service
git -c safe.directory=/home/clawd/worktrees/hermes-licencas-acompanhamento diff --check
```

Complementar com regressão de config/journal/inbound/delivery e testes Node se o produtor mudar. Verificar sintaxe systemd não é instalar/iniciar nem comprovar isolamento real. `/codex:review` será gate canônico do futuro diff de implementação; revisão documental independente não o substitui.

## 10. Gates, dívida e rollback

- Fechamento técnico U10 depende de montagem isolada, exclusão vitalícia, contrato/evidência suficiente e testes de fronteira. São entregas pendentes, não falhas novas já demonstradas.
- Ativação ainda exige identidade/release/config/credenciais provisionadas com autorização, manifesto/barreiras, A1 real, BackendB2, principals/policy, reconciliação explícita G5-root universal e prova operacional restrita.
- P0/P1 bloqueiam; P2/P3 U8/U9 permanecem dívida, sem rodada extra. Não promover indiscriminadamente toda pendência a finding de segurança.
- Evidências antigas `u10/prereqs.txt` e `directive-syntax-scratch.txt` são históricas: scratch systemd rc=0 prova só sintaxe; suas conclusões CLI/U9b foram corrigidas aqui. Não reescrever logs para simular novo resultado.
- Rollback futuro autorizado: parar somente consumidor e revogar policy/capability/epoch; manter manifesto, guardas, A1, diário, spool, unknown, histórico e Portal. Disabled nunca devolve piloto ao legado.
- Rollback desta revisão documental: restaurar versão anterior deste BDD sem tocar runtime; sem rollback operacional necessário.
- Não objetivos: novo bot/transporte/scheduler/router, agenda/banco paralelos, segundo writer WhatsApp, morning_prompt, expansão a outros grupos ou redução implícita dos poderes administrativos.

---

# Rodada de implementação desativada — 29/11/2026 (contrato congelado ANTES de código)

As seções 1–10 acima são o registro **histórico** da rodada documental e não foram reescritas. Esta seção 11 acrescenta o contrato fechado, a autorização atual e o plano de implementação. Onde a §1 diz "NÃO implementada", valia para aquela rodada; o estado atual está em §11.9.

## 11.1 Autorização atual e fronteiras

- Glauco respondeu «Ok» ao próximo passo (29/11/2026): implementar U10 **desativada**, testes locais e revisão. Classificação full. Executor: Claude Code como `clawd`; um escritor na worktree, branch `feat/licencas-gateway-a2`, base `aaff2044c`.
- Cópia do BDD anterior preservada fora do repositório (`licencas-acompanhamento-context/U10-orig/bdd-original.md`, sha256 `07b536a1…2ff22`). O script de checkpoint (`git add` indiscriminado) NÃO foi invocado.
- Proibido: credenciais/perfis/configuração operacional/serviços/produção reais; consumidor ou bridge reais; envio de mensagem, RPC, Portal, WhatsApp; instalar unit; commit/push; tocar U2/U3/U9/`whatsapp.py`. Só fixtures sintéticas temporárias, loopback com porta efêmera e clientes reais.
- G5-grupo aceito com administrativo preservado. **G5-root universal continua gate não reconciliado**; nada aqui o declara resolvido. Nenhum PASS operacional decorre de teste sintético.
- Arquivos (9): `gateway/licencas_connector_main.py`, `gateway/licencas_scope_evidence.py`, `deployment/systemd/hermes-licencas-connector.service`, `tests/gateway/test_licencas_connector_service.py`, `tests/gateway/test_licencas_scope_evidence.py`, `scripts/whatsapp-bridge/bridge.js`, `scripts/whatsapp-bridge/durable-inbox.js`, `scripts/whatsapp-bridge/durable-inbox.test.mjs`, este BDD. Limitação técnica que impeça requisito essencial = bloqueio explícito, nunca bypass silencioso.

## 11.2 Decisão arquitetural

Adapter + composição explícita. Evidência é infraestrutura (`licencas_scope_evidence`), lifecycle é aplicação (`licencas_connector_main`); Portal/RPC seguem autoridade exclusiva. Sem U9b, bot, bridge, scheduler, registry ou framework novos. `/health` e as seis rotas/DTOs U3 não mudam.

## 11.3 Contrato produtor (A1) — extensão somente da sonda `POST /edit`

- Pedido: JSON exatamente `{chatId: <grupo configurado>}` + header `X-Hermes-Scope-Challenge` (hex64 minúsculo, aleatório, uso único). Nunca messageId/message/attempt_id/conteúdo.
- O guard durável recusa primeiro: exatamente `403 {error: legacy_route_disabled_for_durable_group, route: /edit}`. Nesse caso, e só na sonda estrita com nonce válido, a resposta ganha `X-Hermes-Scope-Evidence` e `Cache-Control: no-store`. Corpo/status inalterados.
- `installDurableRoutes(app, transport, log, scopeEvidence?)`: callback opcional `(req, snapshot) -> string | null`. Falha/exceção/`null` = 403 sem header de evidência. Chamadores e guards existentes preservados.
- `transport.scopeSnapshot(groupJid)` somente leitura: não é `accountGate`, não cria binding/claim/ack/persistência/envio.
- Codec: header único; base64url canônico sem padding de JSON UTF-8 compacto, ≤4096 bytes codificados; chaves duplicadas/extras/ausentes, tipos errados (bool≠int), unicode inválido e codificação não canônica rejeitados. Objeto fechado: `schema="hermes.whatsapp.scope-evidence.v1"`, `challenge` (eco), `endpoint` (loopback numérico de `req.socket.localAddress/localPort`, nunca Host), `bridge_instance` (UUIDv4 por inicialização), `connection_epoch` (safe int ≥0, incrementa a cada substituição/desconexão do socket), `owner_epoch` (UUIDv4 por aquisição real), `spool_id` (sha256 de `["spool.v1",realpath,dev,ino]`), `group_jid`, `group_count`, `connected`, `ownership_held`, `binding_durable` (só `binding?.durable===true`), `account_jid|null`, `binding_id|null`, `mode` (`bot|self-chat`), `effective_prefix` (≤512 bytes; bot vazio, self-chat o valor realmente aplicado por `formatOutgoingMessage`). Sem segredo/conversa/conteúdo de spool/auth-state.

## 11.4 Contrato consumidor

- Origem: `--bridge-owner-uid` (técnico, vindo de unit root-owned; sem schema U2 novo); recusado se igual ao UID do consumidor. Verificador Linux por `/proc/net/tcp{,6}`: listener do endpoint exato, único, com o UID esperado e inode; conexão estabelecida com tupla reversa do socket servidor do mesmo UID; conferência **antes de transmitir** (backend de rede do httpcore, após `connect`, antes do primeiro byte). Sem visibilidade, ambiguidade, inode trocado ou dono falso = fail closed. Sem UID autodeclarado em JSON. Sem defesa contra root.
- Operações U3 usam o mesmo transporte verificador (`ScopedDurableBridge` substitui o cliente HTTP interno da `DurableBridge` real; sem retry/reconnect automático) e conferem o mesmo listener (inode) da sonda; troca exige nova sonda.
- Frescor: sonda com timeout total 2 s, validade monotônica início+2 s, nonce de uso único sem cache entre pedidos; renovada antes de **cada** operação U3. Invalidação imediata em erro/timeout/expiração, divergência de endpoint/listener/bridge_instance/connection_epoch/owner_epoch/spool, desconexão, grupo errado, prefixo não vazio.
- H4 = recusa exata + escopo único de grupo + origem. H7 = origem/escopo + modo válido + prefixo efetivo vazio. H5 = conectado + ownership + binding durável + `account_jid == config.client.instance_id` + `binding_id == config.client.account_binding_hash`. H4/H7 falsos fecham antes do negócio (o adapter nega com `BridgeError(SCOPE)`); H5 falso isolado suspende só a cobrança (U9). Evidência não promete disponibilidade futura.

## 11.5 Montagem e lifecycle

`python -m gateway.licencas_connector_main --config CAMINHO_ABSOLUTO --bridge-owner-uid UID`. `--help` offline. Loader U2 real (inclusive credenciais com `enabled=false`); config inválida → erro sanitizado ≠0; disabled válido → saída normal 0, sem ciclo/rede/lock. Enabled: estado privado + `flock` exclusivo não bloqueante em `state_dir/consumer.lock` ANTES de diário/ciclo/IO (regular, dono, linkcount 1, `O_NOFOLLOW|O_CLOEXEC`, inode estável, sem unlink/recriar) até o fim do cleanup; monta `LicencasClient`, `LicencasJournal(state_dir/journal)`, `DurableBridge` + adapter, uma `LicencasConnector.run(stop)`. SIGTERM/SIGINT pedem stop, aguardam 20 s, cancelam e aguardam; `finally` fecha tudo e solta a trava por último. Não encerra bridge/gateway; unknown/tentativa original preservados.

## 11.6 Unit (artefato NÃO instalado)

Release root-owned somente leitura fora de `/root`, UID dedicado sem login/sudo/caps, config pública root-owned, `StateDirectory` privado, dois `LoadCredential` canônicos U2, `NoNewPrivileges`, `ProtectSystem=strict`, `ProtectHome=yes`, `UMask=0077`, `CapabilityBoundingSet=` vazio, `PrivateTmp`, sem `PrivateNetwork`, `Restart=on-failure`/`RestartSec=5s`, `StartLimitIntervalSec=60`/`StartLimitBurst=3`, `TimeoutStopSec=30s`, sem `BindsTo/PartOf/Requires` que pare a bridge, sem segredo em env/argv, paths de template.

## 11.7 Tarefas, comandos e matriz inversa

| Caso | Arquivos / testes |
|---|---|
| A01 montagem real | `licencas_connector_main.py` / `test_licencas_connector_service.py` |
| A02 inválida/disabled | idem |
| A03 trava vitalícia | idem (concorrência, symlink, inode) |
| A05/A06 SIGTERM, unknown | idem (subprocesso real, diário real) |
| A07–A09 evidência | `licencas_scope_evidence.py`, `durable-inbox.js`, `bridge.js` / `test_licencas_scope_evidence.py`, `durable-inbox.test.mjs` |
| A10 unit/entrada | `hermes-licencas-connector.service` / `test_licencas_connector_service.py` |
| A11 /health e U3 preservados | regressão dos testes U2/U3/U9 |
| A04, A12, A13 | deployment/ativação: fora desta rodada (gates §11.8) |

Comandos: `bash scripts/run_tests.sh tests/gateway/test_licencas_scope_evidence.py tests/gateway/test_licencas_connector_service.py tests/gateway/test_licencas_connector_config.py tests/gateway/test_licencas_bridge.py tests/gateway/test_licencas_connector.py tests/gateway/test_licencas_journal.py tests/gateway/test_licencas_inbound.py tests/gateway/test_licencas_delivery.py`; `node --test scripts/whatsapp-bridge/durable-inbox.test.mjs`; `systemd-analyze verify deployment/systemd/hermes-licencas-connector.service` (sintaxe; release ausente esperado); `ruff check/format --check`; `git diff --check`; scan dos nove vetores. TDD: RED antes do GREEN.

## 11.8 Risco, rastreabilidade e gates

Riscos: UID dedicado não protege contra root (G5-root aberto); `/proc` pode ser restrito (`hidepid`) → fail closed e bloqueio explícito; o spool_id/owner_epoch são do processo da bridge, não de hardware. Rastreabilidade: cada módulo novo cita `SPEC-LICENCAS-U10/Axx`. Ativação segue exigindo identidade/release/credenciais provisionadas com autorização, A1 real, BackendB2, principals/policy, reconciliação G5-root e prova operacional. Revisão canônica `/codex:review` pendente (ver relatório).

## 11.9 Estado

Preenchido ao fim da rodada em `U10-RESULTADO-2026-11-29.md` e na §12 abaixo.

## 12. Evidência da rodada de implementação (29/11/2026) — U10 implementada, DESATIVADA, NÃO instalada

Estado: código e testes locais sintéticos entregues, não commitados (sem `git add/commit/push`). Nenhum serviço, unit, credencial, bridge/consumidor reais, produção, envio, RPC, Portal ou WhatsApp foi tocado. **Nenhum PASS operacional decorre destes testes; G5-root universal permanece gate não reconciliado.**

| Item | Valor literal |
|---|---|
| HEAD / base | `aaff2044c0f6bdedccc66c32be3cf4594cb741b0` (inalterado) |
| Python (venv real) | `8 files, 924 tests passed, 0 failed` — `licencas_scope_evidence` 52, `licencas_connector_service` 18 (novos); config 61, connector 40, journal 226, inbound 152, bridge 203, delivery 172 |
| Node | `node --test durable-inbox.test.mjs`: `tests 60, pass 59, fail 0, skipped 1` (o skip é o teste preexistente que exige `express` real, ausente; os testes novos usam um shim `node:http` com a mesma superfície). Base antes da U10: 50/49/0/1 |
| RED | Node: 9 falhas antes do JS. Python: coleta falhava com `ModuleNotFoundError: gateway.licencas_scope_evidence` com o módulo ausente (o rascunho do módulo já existia fora da árvore; ver relatório) |
| Mutações | 4 mutações no adaptador (pin do listener, prefixo, prova em cache, UID do listener) foram detectadas por teste |
| `systemd-analyze verify` | só `Command /opt/hermes-licencas/release/venv/bin/python is not executable: No such file or directory` (release ausente, esperado) + ruído de permissão em outra unit do host; prova sintaxe, não isolamento |
| ruff | `check` e `format --check` limpos nos 4 arquivos Python novos; `git diff --check` limpo |
| Codex | `/codex:review --wait --scope working-tree` NÃO executado nesta sessão (slash command de Claude Code); fica para Nina |

Limitações registradas: runner com um só UID — a verificação com UID dono diferente foi exercida com tabela `/proc/net` sintética e com UID esperado errado contra o listener real; o ciclo aberto ponta a ponta roda em processo (`run_service`, UID do runner) e o subprocesso `main` prova o fail-closed. `express` real não instalado. Dívidas (P2/P3) e próximos gates: ver `U10-RESULTADO-2026-11-29.md`.

## 13. Correção P1 da trava vitalícia — contrato congelado ANTES do código (29/11/2026)

Origem: Codex canônico (`U10-CODEX-FINAL-2026-11-29.json`), P1: `run_service` adquiria `ConsumerLock` e nunca chamava `still_held()`. Remover/substituir `consumer.lock` deixava um segundo consumidor travar o novo inode e abrir o mesmo diário com o primeiro ainda ativo. Escopo: SOMENTE este P1 (H5 da §12 preservado; P2/P3 seguem dívida, sem rodada extra). Sem produção, envio real, serviço, credencial, `git add/commit/push`, Codex.

Contrato mínimo (SPEC-LICENCAS-U10/A03):

1. `still_held()` confere, além do descritor travado: (a) `st_nlink == 1`; (b) o caminho `state_dir` canônico ATUAL, reaberto componente a componente sem seguir links, é o mesmo diretório (`st_dev/st_ino`) aberto na aquisição; (c) `consumer.lock` resolvido nesse diretório recém-aberto é o mesmo inode travado. Rename/recriação do `state_dir` ou do arquivo = `False`. Qualquer `OSError`/`ConsumerStateError` na conferência = `False` (fail closed); nenhuma outra exceção é engolida.
2. Supervisão: dentro do lifecycle U9 (`_run_until_stopped`), verificação periódica limitada (`LOCK_CHECK_S`, 0,25 s; a conferência é só `fstat`/`stat`, sem espera). Perda da trava ⇒ cancelar a tarefa do ciclo (mesmo cancel cooperativo da U9, sem grace — não há mais exclusão a proteger), aguardar o término, fechar os recursos e SÓ ENTÃO soltar o descritor; saída `EXIT_STATE` (4), log `event=lock_lost code=lock_replaced`. Sem framework/consumidor novo; `STOP_GRACE_S` e o stop cooperativo permanecem.
3. Guard antes de IO relevante: `ScopedDurableBridge` aceita `guard` opcional (default `None`, U3/U9 intactos); é chamado antes da sonda e de novo imediatamente antes da operação de negócio de CADA chamada; falso ⇒ `BridgeError(SCOPE, "consumer_lock")`, zero pedido de negócio. Reduz a janela do polling para o intervalo entre o guard e o `write` do socket.
4. Sem continuidade: depois da perda, o primeiro serviço não envia, não repete (replay) nem reconcilia. Um segundo processo pode adquirir o novo inode, mas o primeiro DEVE parar.
5. Casos obrigatórios: troca real do arquivo durante ciclo ativo; rename/recriação do `state_dir`; falha do ciclo durante bloqueio externo (supervisor ainda cancela); perda durante encerramento já pedido (stop + perda ⇒ cancelamento imediato, `EXIT_STATE`); `enabled=false` sem trava/supervisor; nenhuma task nem descritor vazando; exceções do ciclo não mascaradas.

Limitação/race residual (honesta): `flock` + conferência de caminho é cooperativa e por amostragem. Há janela de até `LOCK_CHECK_S` (mais o tempo de uma operação já em voo, incluindo escrita de diário e o `POST` já entregue ao socket) entre a troca do arquivo e a parada do primeiro serviço; o guard só cobre o IO da bridge, não escritas do diário (U4 intocada). O primeiro processo nunca consegue "desfazer" um envio já emitido: ele fica `unknown` no diário e é reconciliado pela tentativa original. Quem tem permissão de escrever em `state_dir` (mesmo UID) pode contornar isto; protege contra erro operacional/limpeza, não contra root nem contra o próprio UID malicioso (G5-root segue aberto).

### 13.1 Evidência da correção (29/11/2026) — sem commit; Codex pendente (Nina)

RED antes do código: 6 testes novos falharam (sem supervisão, o serviço não parava; `still_held` ignorava o `state_dir`). GREEN: regressão de oito arquivos `941 passed, 0 failed` (venv real, UID clawd; `run_tests.sh` por arquivo, 8 arquivos OK); `node --test durable-inbox.test.mjs` 60/59/0/1 (inalterado); `ruff check/format` e `git diff --check` limpos. Mutações detectadas: guard desligado; identidade do `state_dir` ignorada em `still_held`; supervisor ausente (RED). Relatório: `U10-LOCK-P1-FIX-2026-11-29.md`.
