CREATE TABLE rcaeval_predictions (
    investigation_id uuid PRIMARY KEY REFERENCES investigations(id),
    case_id text NOT NULL CHECK (case_id ~ '^re2-ob-[0-9a-f]{32}$'),
    prediction jsonb NOT NULL CHECK (jsonb_typeof(prediction) = 'object' AND jsonb_typeof(prediction->'ranks') = 'array'),
    created_at timestamptz NOT NULL DEFAULT now()
);
UPDATE faultlens_schema_version SET version=27;
