CREATE TABLE mcp_audit_log (
    id           BIGSERIAL   PRIMARY KEY,
    ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    tool_name    TEXT        NOT NULL,
    args_summary TEXT        NOT NULL DEFAULT '',
    ok           BOOLEAN     NOT NULL,
    outcome      TEXT        NOT NULL DEFAULT ''
);

CREATE INDEX mcp_audit_log_ts_idx ON mcp_audit_log (ts DESC);
