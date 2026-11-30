# WhatsApp: rules, tools and memory per group

Status: implemented on `feat/whatsapp-group-rules`, not active anywhere. Activation
is a config change plus a gateway restart and belongs to the Licenças cutover.

## What it does

A WhatsApp group can have its own rules text, its own list of toolsets and its
own memory. Everything lives in the `whatsapp:` section of `config.yaml`.

```yaml
whatsapp:
  group_policy: allowlist
  group_allow_from: ["120363433458879409@g.us"]
  channel_prompts:
    "120363433458879409@g.us": |
      Você é o gestor de Alvarás/Licenças deste grupo. Trate só desse assunto.
      Pedido fora do assunto: diga que aqui só se trata de Alvarás/Licenças.
  channel_toolsets:
    "120363433458879409@g.us": ["memory"]
```

| Key | Effect |
|---|---|
| `group_policy`, `group_allow_from` | Already existed. With `allowlist`, only listed groups are answered. |
| `channel_prompts` | Rules text added to the system prompt of that chat. Same key Telegram and Discord use. Works for groups and DMs. |
| `channel_toolsets` | New. Toolsets the agent of that group gets, by exact group JID. |

## What changes once `channel_toolsets` exists

The section is a switch for every WhatsApp group, not only the listed ones:

- A listed group gets exactly its toolsets. The platform toolsets
  (`platform_toolsets.whatsapp`) and the MCP servers are not added.
- A group with no entry gets no tools (`hermes-group-none`). So does a group
  whose entry is not a non-empty list of names, or names `all` or `*`.
- Every group reads and writes its own memory, `memories/groups/<digits of the
  JID>/` (`MEMORY.md` and `USER.md`). It does not see the shared memory, and no
  other conversation sees its memory.
- DMs and other platforms are unchanged. Without the section, groups are
  unchanged too.

JIDs must be written exactly as WhatsApp reports them, quoted, with no spaces.
A key that does not match leaves the group without tools; it never falls back
to the platform toolsets.

The gateway re-reads `config.yaml` on every message, so a new or changed
section applies to the next message. Turning scoping off is different: once the
gateway has seen the section, a config without it (unreadable, empty, saved
halfway, or edited to remove it) does not unscope the groups. Remove the
section and restart the gateway. A gateway started on a file that does not
parse gives WhatsApp groups no tools until the file is fixed.

A scoped group always runs in Hermes own loop on this gateway: proxy mode
(`gateway.proxy_url`) and the `codex_app_server` runtime are skipped for it,
because neither carries the group toolsets, memory or rules.

## Before turning it on for a group

Slash commands are a separate gate. By default every allowed user of a group
can run every slash command, including `/model`, `/codex-runtime` and `/yolo`,
which change the gateway for all conversations. Restrict them in the same
`whatsapp:` section:

```yaml
whatsapp:
  group_allow_admin_from: ["<admin user id>"]
  group_user_allowed_commands: []
```

With an admin listed, everyone else in groups keeps only `/help` and `/whoami`.

## Where it lives

- `gateway/platforms/whatsapp.py`: `channel_prompt` on the message event.
- `gateway/channel_scope.py`: `resolve_channel_toolsets`.
- `gateway/run.py`: the two places that build an agent for a message (normal
  turn and `/background`) use the resolver and set the memory scope while the
  agent is built. `/background` also carries the chat's `channel_prompts` text.
- `tools/memory_tool.py`: `set_memory_scope` / `reset_memory_scope`. A
  `MemoryStore` keeps the scope it was created in, so the background review
  thread, which reuses the agent's store, stays in the group directory.

## Not covered

- `whatsapp.channel_toolsets` is not in `DEFAULT_CONFIG` (`hermes_cli/config.py`).
  A default there must stay distinguishable from an empty mapping, which scopes
  every group.

- Search over past conversations (`session_search`) is not limited to the
  group. Do not list that toolset for a group until it is.
- An external memory provider (`memory.provider`) is not scoped by group. The
  production config has none.
- Skills, context files and `SOUL.md` in the system prompt are the same for
  every conversation.
