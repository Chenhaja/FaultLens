ALTER TABLE investigation_tool_calls DROP CONSTRAINT investigation_tool_calls_tool_name_check;
ALTER TABLE investigation_tool_calls ADD CONSTRAINT investigation_tool_calls_tool_name_check
    CHECK (tool_name IN ('prometheus_discover','prometheus_query','prometheus_read_evidence','loki_discover','loki_query','loki_query_logs','loki_query_stats','loki_read_evidence','tempo_discover','tempo_search','tempo_read_trace','tempo_read_evidence','tcp_tls_check','http_health_check','describe_case','list_metrics','get_metric','get_metrics','search_logs','trace_summary','call_graph'));
UPDATE faultlens_schema_version SET version=31;
