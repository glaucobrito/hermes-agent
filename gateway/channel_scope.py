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

from collections.abc import Mapping

NO_TOOLS_TOOLSET = "hermes-group-none"
_WILDCARD_TOOLSETS = frozenset({"all", "*"})


def resolve_channel_toolsets(
    user_config: object, platform_key: str, chat_type: str, chat_id: str
) -> list[str] | None:
    """Toolsets for a scoped WhatsApp group, or ``None`` when scoping does not apply.

    ``None`` means "keep the platform toolsets": not WhatsApp, not a group, or no
    ``whatsapp.channel_toolsets`` section. Otherwise the list configured for the
    exact JID, or ``[NO_TOOLS_TOOLSET]`` when the entry is missing, malformed or
    asks for every tool.
    """
    if platform_key != "whatsapp" or chat_type != "group":
        return None
    section = user_config.get("whatsapp") if isinstance(user_config, Mapping) else None
    if not isinstance(section, Mapping) or "channel_toolsets" not in section:
        return None
    scoped = section["channel_toolsets"]
    entry = scoped.get(chat_id) if isinstance(scoped, Mapping) else None
    if not isinstance(entry, list) or not entry:
        return [NO_TOOLS_TOOLSET]
    for name in entry:
        if not isinstance(name, str) or not name or name != name.strip():
            return [NO_TOOLS_TOOLSET]
        if name in _WILDCARD_TOOLSETS:
            return [NO_TOOLS_TOOLSET]
    return list(entry)
