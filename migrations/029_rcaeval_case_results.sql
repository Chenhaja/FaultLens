CREATE TABLE rcaeval_case_results (
    investigation_id uuid PRIMARY KEY REFERENCES investigations(id),
    result jsonb NOT NULL CHECK (jsonb_typeof(result) = 'object'),
    created_at timestamptz NOT NULL DEFAULT now()
);
UPDATE faultlens_schema_version SET version=29;
