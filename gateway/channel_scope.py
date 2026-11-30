"""Per-group scope for WhatsApp conversations.

``whatsapp.channel_toolsets`` in ``config.yaml`` maps a group JID to the list
of toolsets that group's agent gets::

    whatsapp:
      channel_toolsets:
        "120363433458879409@g.us": ["memory"]

Once the section exists every WhatsApp group is scoped: a group with no valid
entry gets no tools at all, and each group reads and writes its own memory
directory. DMs, other platforms and installs without the section are untouched.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping

NO_TOOLS_TOOLSET = "hermes-group-none"
_WILDCARD_TOOLSETS = frozenset({"all", "*"})

# The gateway re-reads config.yaml on every message and gets {} when the file
# cannot be read or parsed. A typo in the file must not hand a scoped group the
# platform toolsets and the shared memory, so the last section seen in a
# readable config stays in force until a readable config says otherwise.
_UNSEEN = object()  # no readable config seen yet
_ABSENT = object()  # readable config without the section: scoping is off
_last_section: object = _UNSEEN


def _config_file_is_broken() -> bool:
    """True when config.yaml exists but is not a YAML mapping (or cannot be read)."""
    try:
        import yaml

        from hermes_cli.config import get_config_path

        path = get_config_path()
        if not path.exists():
            return False
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except Exception:
        return True
    return data is not None and not isinstance(data, Mapping)


def _channel_toolsets_section(user_config: object) -> object:
    """The ``whatsapp.channel_toolsets`` value in force, or ``_ABSENT``."""
    global _last_section
    if isinstance(user_config, Mapping) and user_config:
        whatsapp = user_config.get("whatsapp")
        present = isinstance(whatsapp, Mapping) and "channel_toolsets" in whatsapp
        _last_section = copy.deepcopy(whatsapp["channel_toolsets"]) if present else _ABSENT
        return _last_section
    # Nothing usable was read this time.
    if _last_section is not _UNSEEN:
        return _last_section
    # Never saw a readable config: an absent or empty file is a plain install
    # (scoping off); a file that does not parse may be hiding the section, so
    # groups get the empty section and therefore no tools.
    return None if _config_file_is_broken() else _ABSENT


def resolve_channel_toolsets(
    user_config: object, platform_key: str, chat_type: str, chat_id: str
) -> list[str] | None:
    """Toolsets for a scoped WhatsApp group, or ``None`` when scoping does not apply.

    ``None`` means "keep the platform toolsets": not WhatsApp, not a group, or no
    ``whatsapp.channel_toolsets`` section. Otherwise the list configured for the
    exact JID, or ``[NO_TOOLS_TOOLSET]`` when the entry is missing, malformed or
    asks for every tool. While config.yaml is unreadable the last readable
    section applies; with none to fall back on, groups get no tools.
    """
    if platform_key != "whatsapp" or chat_type != "group":
        return None
    scoped = _channel_toolsets_section(user_config)
    if scoped is _ABSENT:
        return None
    entry = scoped.get(chat_id) if isinstance(scoped, Mapping) else None
    if not isinstance(entry, list) or not entry:
        return [NO_TOOLS_TOOLSET]
    for name in entry:
        if not isinstance(name, str) or not name or name != name.strip():
            return [NO_TOOLS_TOOLSET]
        if name in _WILDCARD_TOOLSETS:
            return [NO_TOOLS_TOOLSET]
    return list(entry)


def keep_turn_in_hermes(turn_route: dict) -> dict:
    """Route for a scoped group's turn: always Hermes' own loop.

    The ``codex_app_server`` runtime hands the whole turn to a Codex
    subprocess with its own terminal and file tools; that subprocess never sees
    the group's toolsets or rules. Same credentials, Responses API instead,
    which is what the background review fork already does.
    """
    runtime = turn_route.get("runtime") or {}
    if runtime.get("api_mode") != "codex_app_server":
        return turn_route
    kept = dict(turn_route, runtime=dict(runtime, api_mode="codex_responses"))
    signature = turn_route.get("signature")
    if isinstance(signature, tuple):
        kept["signature"] = tuple(
            "codex_responses" if part == "codex_app_server" else part for part in signature
        )
    return kept
