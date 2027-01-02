-- Null distinguishes pre-archive and non-production delivery from an empty archive.
ALTER TABLE turns ADD COLUMN tool_trajectory jsonb;
ALTER TABLE turns ADD CONSTRAINT turns_tool_trajectory_array
    CHECK (jsonb_typeof(tool_trajectory) = 'array');

-- Existing provenance paths keep their Evidence IDs. New mapping versions
-- point to the Turn result position, not to a second payload store.
ALTER TABLE service_mapping_versions
    ADD COLUMN observation_step_seq integer CHECK (observation_step_seq > 0),
    DROP CONSTRAINT service_mapping_version_provenance,
    ADD CONSTRAINT service_mapping_version_provenance CHECK (
        (evidence_turn_id IS NOT NULL AND (evidence_id IS NOT NULL) <> (observation_step_seq IS NOT NULL)
         AND evidence_source IS NOT DISTINCT FROM source
         AND scope IS NULL AND evidence_scope IS NULL
         AND evidence_investigation_id IS NULL AND evidence_target IS NULL)
        OR
        (evidence_turn_id IS NULL AND observation_step_seq IS NULL AND (status <> 'verified' OR (
            evidence_id IS NOT NULL AND evidence_source=source AND evidence_scope IS NOT DISTINCT FROM scope
            AND evidence_investigation_id IS NOT NULL AND length(btrim(evidence_target)) > 0
        )))
    );

ALTER TABLE topology_observations
    ALTER COLUMN evidence_id DROP NOT NULL,
    ADD COLUMN observation_step_seq integer CHECK (observation_step_seq > 0),
    ADD CONSTRAINT topology_observation_provenance CHECK (
        (evidence_id IS NOT NULL AND observation_step_seq IS NULL)
        OR (evidence_id IS NULL AND turn_topology_batch_id IS NOT NULL AND observation_step_seq IS NOT NULL)
    );
