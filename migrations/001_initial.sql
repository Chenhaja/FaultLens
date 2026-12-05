CREATE TABLE conversations (
    id uuid PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    next_seq bigint NOT NULL DEFAULT 1
);
CREATE TABLE messages (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL REFERENCES conversations(id),
    role text NOT NULL CHECK (role IN ('user', 'assistant')),
    content text NOT NULL CHECK (length(btrim(content)) > 0),
    seq bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(conversation_id, seq)
);
CREATE TABLE turns (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL REFERENCES conversations(id),
    user_message_id uuid NOT NULL REFERENCES messages(id),
    assistant_message_id uuid REFERENCES messages(id),
    job_id bigint NOT NULL UNIQUE REFERENCES procrastinate_jobs(id),
    status text NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    response jsonb,
    error_code text,
    error_message text,
    sensitive_processed boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'succeeded') = (assistant_message_id IS NOT NULL AND response IS NOT NULL)),
    CHECK (status != 'failed' OR (error_code IS NOT NULL AND error_message IS NOT NULL))
);
CREATE UNIQUE INDEX one_active_turn ON turns(conversation_id) WHERE status IN ('queued', 'running');
