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

# The gateway re-reads config.yaml on every message. That read comes back {}
# when the file cannot be read or parsed, and a file caught half-saved can parse
# and simply lack the section. None of that may hand a scoped group the platform
# toolsets and the shared memory, so once this process has seen the section it
# stays scoped: a newer section replaces the remembered one, a config without
# the section does not. Turning scoping off takes a gateway restart. The gateway
# seeds the policy at startup.
_UNSEEN = object()  # this process has not seen the section
_ABSENT = object()  # scoping is off
_last_section: object = _UNSEEN


def _read_config_file() -> tuple[str, Mapping | None]:
    """Read config.yaml once: ``("ok", mapping)``, ``("empty", None)`` or ``("broken", None)``.

    ``empty`` is a missing file or one with no content; ``broken`` is a file
    that exists but cannot be read as a YAML mapping.
    """
    try:
        import yaml

        from hermes_cli.config import get_config_path

        path = get_config_path()
        if not path.exists():
            return "empty", None
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except Exception:
        return "broken", None
    if data is None or data == {}:
        return "empty", None
    return ("ok", data) if isinstance(data, Mapping) else ("broken", None)


def _section_in(config: object) -> object:
    whatsapp = config.get("whatsapp") if isinstance(config, Mapping) else None
    if isinstance(whatsapp, Mapping) and "channel_toolsets" in whatsapp:
        return whatsapp["channel_toolsets"]
    return _ABSENT


def _channel_toolsets_section(user_config: object) -> object:
    """The ``whatsapp.channel_toolsets`` value in force, or ``_ABSENT``."""
    global _last_section
    section = _section_in(user_config)
    readable = isinstance(user_config, Mapping) and bool(user_config)
    if section is _ABSENT and _last_section is _UNSEEN and not readable:
        # Nothing usable was read and nothing is remembered. Look at the file
        # itself: the caller's read may have raced a save, and a file that
        # does not parse may be hiding the section (groups then get no tools).
        state, on_disk = _read_config_file()
        if state == "broken":
            return None
        section = _section_in(on_disk)
    if section is not _ABSENT:
        _last_section = copy.deepcopy(section)
    return _ABSENT if _last_section is _UNSEEN else _last_section


def remember_channel_policy(user_config: object) -> None:
    """Seed the policy at gateway startup, before any WhatsApp turn needs it."""
    _channel_toolsets_section(user_config)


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
