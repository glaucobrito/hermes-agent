# Licenças — isolamento do conector: U2 (configuração própria do conector)

<!-- #atende:SPEC-licencas-acompanhamento/REQ-R4 REQ-R5 REQ-R8 -->

Fonte: `DELTA-ISOLAMENTO-2026-11-28.md` (U2, "Design / layer doctrine"), `B-EXECUTION-CONTRACTS.md` §5,
`A2-CONSUMER-COMPLEMENTO.md` (configuração, E2). Baseline: `9cea13681` + U1 (`licencas-isolation-bdd.md`).
Esta unidade **não** implementa bridge, diário, parser, textos, entrada, entrega, ciclo nem serviço (U3–U10),
não cria consumidor e não ativa nada: é só o carregador de configuração do futuro processo conector.

## Arquivos

| Arquivo | Papel |
|---|---|
| `gateway/licencas_connector_config.py` | `load_connector_config(...)`, `ConnectorConfig`, `ConnectorConfigError` |
| `tests/gateway/test_licencas_connector_config.py` | Arquivos reais temporários; nenhum mock do carregador |
| `docs/plans/licencas-connector-config-bdd.md` | Este documento |

`hermes_cli/config.py` **não muda**: a seção legada `licencas_followup` do `config.yaml` continua sendo só
da guarda (U1) e do cliente por compatibilidade; o conector **não a lê** (ver "Fronteira").

## Fronteira público × segredo

| Dado | Onde vive | Quem lê |
|---|---|---|
| Nove campos do cliente, `enabled`, endpoint técnico da bridge, diretório de estado | arquivo JSON **próprio e não secreto** do conector (caminho injetado) | só `load_connector_config` |
| `capability` e chave HMAC | **dois arquivos** do diretório `LoadCredential` (`CREDENTIALS_DIRECTORY` ou caminho injetado) | só `load_connector_config` |
| Qualquer coisa de `HERMES_HOME` (`config.yaml`, `.env`, auth-state, DB, perfil) | perfil Hermes | **ninguém neste módulo** |

- Sem fallback: credencial ausente nunca vira variável de ambiente nem seção do `config.yaml`.
- `CREDENTIALS_DIRECTORY` entra só como **caminho** (entrada trusted do processo), nunca valor de segredo.
- O módulo não importa `run_agent`, `gateway.run`, `tools`, `dotenv` e **não acrescenta nenhum módulo** além dos que `licencas_client` já carrega (provado em subprocesso). `hermes_cli.config` e `agent` entram **transitivamente** pela cadeia já existente `licencas_client` → `licencas_followup` (U1, `hermes_constants`); importar não lê perfil, mas o conector futuro herda esse acoplamento (débito P3 abaixo); a guarda do gateway nunca
  importa este módulo. Importar não lê arquivo, ambiente nem rede; carregar também não abre socket.
- Esta unidade não resolve G5-root universal: root lê os dois arquivos. Segue aberto.

## Esquema do arquivo de configuração (versão 1)

JSON UTF-8, ≤ 16 KiB, objeto na raiz, **chave duplicada, `NaN`/`Infinity`, chave extra ou ausente → recusa**:

```json
{"version": 1, "enabled": false,
 "client": {"api_url": "...", "signed_pathname": "...", "key_id": "...", "principal_id": "...",
            "instance_id": "...", "policy_id": "...", "group_jid": "...",
            "policy_epoch": 1, "account_binding_hash": "..."},
 "bridge": {"url": "http://127.0.0.1:<porta>"},
 "state_dir": "/caminho/absoluto/de/estado"}
```

| Campo | Tipo e limite |
|---|---|
| `version` | inteiro exatamente `1` (booleano recusado) |
| `enabled` | booleano. É do **consumidor** (U9); `false` nunca devolve o grupo ao legado: a proteção é a da guarda/manifesto (U1) e não depende deste arquivo |
| `client` | exatamente as nove chaves `LICENCAS_YAML_KEYS` do cliente. **Validação reusada** chamando `load_licencas_config` com leitor próprio e mapa fechado; nada é revalidado aqui. Valores preservados literalmente (sem normalizar, sem derivar `account_binding_hash`) |
| `bridge.url` | `http://` + IP literal de loopback (`127.0.0.1` ou `[::1]`) + porta 1..65535, sem usuário, caminho, query nem fragmento; exatamente como escrito |
| `state_dir` | caminho absoluto ≤ 1024 caracteres, normalizado (sem `//`, `.`, `..`, barra final, NUL), não pode estar dentro do diretório de credenciais nem ser ele. Não é criado nem tocado aqui (systemd `StateDirectory`/U4) |

Credenciais (nomes técnicos fixos, **conteúdo** nunca em erro/repr/log): `licencas-capability` e
`licencas-hmac-key-b64`. Texto UTF-8 ≤ 1024 bytes, uma única `\n` final opcional; o resto é validado pelo cliente
(`LicencasClientConfig`).

## Confiança dos arquivos (descritor aberto com `O_NOFOLLOW`, `fstat`)

| Alvo | Exigência |
|---|---|
| Arquivo de configuração | regular, link físico único, dono = usuário do processo ou root, sem escrita para grupo/outros, sem bits especiais |
| Diretório de credenciais | diretório real (não link), dono = usuário do processo ou root, sem acesso para grupo/outros |
| Arquivo de credencial | aberto relativo ao diretório já validado; regular, link único, dono idem, modo sem bits além de `0600` |
| Sem `O_NOFOLLOW`/`geteuid` (Windows) | recusa (`platform_unsupported`) |
| ACL do `LoadCredential` (systemd 257) | aceita **só** a ACL de acesso exata do systemd: um único `user:<euid>` sem escrita, `group::---`, `other::---`, sem grupo nomeado, máscara sem escrita; aí o modo pode ter os bits de grupo da máscara (diretório sem `0o7027`, arquivo sem `0o7137`). Xattr ausente, malformado, versão/etiqueta desconhecida ou qualquer outro acesso nomeado: recusa como antes |

Pais do caminho não são auditados (limite: caminho confiado pelo operador/systemd).

## Erro

`ConnectorConfigError(LicencasConfigError)`: `action = DO_NOT_RETRY`, `reason` (código fixo), `field` (nome de
campo/arquivo técnico). A mensagem é só `licencas connector reason=<código> field=<nome>`; sem valor, caminho,
`__cause__` nem `__context__`. `LicencasConfigError` do cliente vira `reason=client_config` com o nome do campo
(chave `api_url` etc.; segredos viram o nome do arquivo de credencial).

Códigos: `platform_unsupported`, `config_path`, `config_untrusted`, `config_unreadable`, `config_too_large`,
`config_json`, `config_duplicate_key`, `config_root`, `config_version`, `unexpected_key`, `missing_key`,
`secret_in_config`, `secret_in_environment`, `enabled`, `client_config`, `bridge_url`, `state_dir`,
`credentials_dir_missing`, `credentials_dir_untrusted`, `credential_missing`, `credential_untrusted`,
`credential_unreadable`, `credential_too_large`, `credential_encoding`.

Ordem (falha fechada no primeiro erro): plataforma → ambiente contaminado (nomes `LICENCAS_CAPABILITY` /
`LICENCAS_HMAC_KEY_B64` presentes, mesmo vazios) → arquivo de configuração → campos públicos (`client` validado
antes de qualquer credencial ser aberta) → diretório e arquivos de credencial.

## Cenários (BDD) → testes em `tests/gateway/test_licencas_connector_config.py`

| # | Dado / Quando / Então | Teste |
|---|---|---|
| 1 | configuração e credenciais corretas → `ConnectorConfig` com o `LicencasClientConfig` do cliente, literais preservados | `test_valid_files_load_and_preserve_scope_literally` |
| 2 | `CREDENTIALS_DIRECTORY` no ambiente injetado resolve o diretório; sem ele e sem caminho → recusa | `test_credentials_directory_comes_from_the_injected_environment`, `test_missing_credentials_directory_fails_closed` |
| 3 | `enabled=false` carrega e não muda nenhum campo de escopo | `test_disabled_config_still_loads_with_the_same_scope` |
| 4 | chave extra, ausente, duplicada, tipo errado em cada nível | `test_unexpected_missing_and_duplicate_keys_are_refused` |
| 5 | JSON inválido, não UTF-8, `NaN`, > 16 KiB, raiz não objeto, versão errada | `test_malformed_config_documents_are_refused` |
| 6 | cada um dos nove campos inválidos devolve o nome do campo (validador do cliente) | `test_each_client_field_is_validated_by_the_client_validator` |
| 7 | URL da bridge fora do contrato | `test_bridge_url_must_be_exact_loopback_http` |
| 8 | `state_dir` relativo, não normalizado, dentro das credenciais | `test_state_dir_must_be_absolute_normalized`, `test_state_dir_must_stay_outside_the_credentials_directory` |
| 9 | configuração: symlink, FIFO, dono, escrita de grupo, link físico | `test_untrusted_config_files_are_refused` |
| 10 | credenciais: diretório symlink/permissivo, arquivo ausente, symlink, permissão, FIFO, link físico, grande, não UTF-8, vazio | `test_untrusted_credential_files_are_refused`, `test_credential_content_is_validated_by_the_client` |
| 11 | segredo em qualquer nível do JSON ou nome de variável contaminada → recusa sem revelar valor | `test_secret_key_in_config_is_refused_without_revealing_it`, `test_inherited_secret_environment_is_refused_by_name_only` |
| 12 | segredo nunca aparece em erro, `repr`, `str`, log (`caplog`) | `test_secrets_never_surface_in_errors_repr_or_logs` |
| 13 | não lê `HERMES_HOME`, `config.yaml`, `.env`, auth-state; nenhum socket | `test_loader_never_touches_the_hermes_profile`, `test_loader_opens_no_socket` |
| 14 | importar não faz efeito; módulos proibidos não entram; guarda não importa o conector | `test_import_has_no_side_effects_or_forbidden_modules`, `test_guard_does_not_import_the_connector_config` |
| 15 | ordem: campo público ruim falha antes de abrir credencial | `test_public_fields_fail_before_any_credential_is_opened` |
| 16 | erro é tipado, `DO_NOT_RETRY`, sem causa/contexto | `test_error_contract` |

## Nível dos testes (honesto)

- Arquivos, diretórios, modos, symlinks, FIFOs, links físicos: **reais** em `tmp_path`.
- `LicencasClientConfig`/`load_licencas_config`: **reais**, não substituídos.
- Único dublê: o mapa de ambiente injetado (porta do processo), contrato explícito: `Mapping[str, str]`.
- `monkeypatch` só como **tripwire** que delega ao real ou falha alto (registro de `os.open`, proibição de socket, remoção de `O_NOFOLLOW`); nada substitui o carregador nem o validador do cliente.
- Mutação (evidência `mutation.log`): afrouxar permissão de credencial, ignorar ambiente contaminado, tirar `O_NOFOLLOW` e aceitar chave duplicada fazem testes falharem.
- **Não provado aqui:** dono diferente do usuário do processo/root (não se faz `chown` sem privilégio; o ramo é
  coberto por inspeção e fica como débito P3), leitura real por `LoadCredential` do systemd (U10; a recusa com systemd 257 foi achada no host real em 30/11/2026 e os testes de ACL usam xattr real do kernel em `tmp_path`, mas não a unidade systemd), integração
  com bridge/Edge (U3/U9), qualquer garantia contra root (G5-root universal aberto).

## Comandos reais

```sh
HOME=/tmp/u1-home scripts/run_tests.sh tests/gateway/test_licencas_connector_config.py \
    -- -p no:cacheprovider -q
HOME=/tmp/u1-home scripts/run_tests.sh tests/gateway/test_whatsapp_group_gating.py \
    tests/gateway/test_licencas_client.py -- -p no:cacheprovider -q
ruff check gateway/licencas_connector_config.py tests/gateway/test_licencas_connector_config.py
git diff --check
```

Evidência em `/home/clawd/licencas-hermes-evidence/u2/`.

## Débito (P2/P3; não reabre rodada)

| # | Grau | Débito |
|---|---|---|
| 1 | P2 | G5-root universal aberto: root lê config e credenciais |
| 2 | P3 | Ramo "dono ≠ usuário/root" sem teste automatizado (exige privilégio) |
| 3 | P3 | Verificação `account_binding_hash == sha256(["account.v1", instance_id])` (E2) fica no ciclo (U9); aqui só literal |
| 4 | P3 | `licencas_client` → `licencas_followup` importa `hermes_cli.config`/`agent` no import: o conector isolado ainda carrega código do Hermes (sem ler perfil); separar exige mexer em U1/cliente, fora de U2 |
| 5 | P3 | Pais do caminho de configuração/credencial não auditados |
