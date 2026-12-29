-- Keep canonical proof disjoint from legacy Investigation evidence. The
-- immutable pointer deliberately does not pin the observation payload via FK.
ALTER TABLE service_mapping_versions
    ADD COLUMN evidence_turn_id uuid,
    DROP CONSTRAINT service_mapping_versions_check,
    ADD CONSTRAINT service_mapping_version_provenance CHECK (
        (evidence_turn_id IS NOT NULL AND evidence_id IS NOT NULL
         AND evidence_source IS NOT DISTINCT FROM source
         AND scope IS NULL AND evidence_scope IS NULL
         AND evidence_investigation_id IS NULL AND evidence_target IS NULL)
        OR
        (evidence_turn_id IS NULL AND (status <> 'verified' OR (
            evidence_id IS NOT NULL AND evidence_source=source AND evidence_scope IS NOT DISTINCT FROM scope
            AND evidence_investigation_id IS NOT NULL AND length(btrim(evidence_target)) > 0
        )))
    );

-- The observation writer attests acquisition success before any model-facing
-- redaction. Older rows can still prove success through their retained envelope.
ALTER TABLE turn_evidence ADD COLUMN acquisition_succeeded boolean;

-- One canonical settlement per exact logical call. No model input or evidence
-- payload is copied here. A saved result is coupled to the appended version.
CREATE TABLE turn_service_mapping_receipts (
    conversation_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    model_turn integer NOT NULL CHECK (model_turn > 0),
    call_id text NOT NULL CHECK (call_id <> ''),
    selected_investigation_id uuid,
    inputs_digest bytea NOT NULL CHECK (octet_length(inputs_digest) = 32),
    mapping_id uuid UNIQUE REFERENCES service_mapping_versions(id),
    error_code text CHECK (error_code IN (
        'invalid_service_mapping_arguments', 'service_mapping_source_unavailable', 'service_mapping_evidence_unavailable'
    )),
    PRIMARY KEY (conversation_id,turn_id,model_turn,call_id),
    FOREIGN KEY (conversation_id,turn_id) REFERENCES turns(conversation_id,id),
    FOREIGN KEY (conversation_id,selected_investigation_id) REFERENCES investigations(conversation_id,id),
    CHECK ((mapping_id IS NULL) <> (error_code IS NULL))
);
CREATE TRIGGER turn_service_mapping_receipt_immutable BEFORE UPDATE OR DELETE ON turn_service_mapping_receipts
    FOR EACH ROW EXECUTE FUNCTION protect_service_mapping_version();
