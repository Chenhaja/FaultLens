"""Build and compact model-visible context without changing stored history."""

from .manager import (
    READ_CONTEXT_TOOL as READ_CONTEXT_TOOL,
    compact_messages as compact_messages,
    identify_context as identify_context,
    is_summary_message as is_summary_message,
    prepare_context as prepare_context,
    protocol_messages as protocol_messages,
    read_summary_message as read_summary_message,
    summary_message as summary_message,
)
