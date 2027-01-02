"""Shared display-name rule for delivery and historical reads."""

def investigation_display_name(content: str | None, fallback: str) -> str:
    """Prefer a short first report/handoff line; retain the original user request as fallback."""
    if isinstance(content, str):
        for line in content.splitlines():
            candidate = line.strip().lstrip("#* `>-\t").strip()
            if candidate:
                return candidate[:200]
    return fallback.strip()[:200] or "Investigation"
