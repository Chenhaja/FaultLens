-- Null distinguishes pre-archive and non-production delivery from an empty archive.
ALTER TABLE turns ADD COLUMN tool_trajectory jsonb;
ALTER TABLE turns ADD CONSTRAINT turns_tool_trajectory_array
    CHECK (jsonb_typeof(tool_trajectory) = 'array');
