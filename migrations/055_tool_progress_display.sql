ALTER TABLE tool_progress
    ADD COLUMN display_name text CHECK (char_length(display_name) BETWEEN 1 AND 96),
    ADD COLUMN input_preview jsonb NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(input_preview) = 'object' AND octet_length(input_preview::text) <= 512);
