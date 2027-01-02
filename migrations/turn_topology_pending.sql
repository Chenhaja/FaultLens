-- Pending canonical Turn topology schema. Wire into migration packaging only once #74 is integrated.
CREATE TABLE turn_topology_batches (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    model_turn integer NOT NULL CHECK (model_turn > 0),
    operation_key text NOT NULL CHECK (operation_key ~ '^[0-9a-f]{64}$'),
    selected_investigation_id uuid,
    FOREIGN KEY (conversation_id,turn_id) REFERENCES turns(conversation_id,id),
    FOREIGN KEY (conversation_id,selected_investigation_id) REFERENCES investigations(conversation_id,id),
    UNIQUE (turn_id,model_turn,operation_key)
);
CREATE INDEX turn_topology_conversation ON turn_topology_batches(conversation_id,turn_id);
CREATE TRIGGER turn_topology_batch_immutable BEFORE UPDATE OR DELETE ON turn_topology_batches
    FOR EACH ROW EXECUTE FUNCTION protect_service_mapping_refresh();

ALTER TABLE topology_observations
    ADD COLUMN turn_topology_batch_id uuid REFERENCES turn_topology_batches(id),
    ADD CONSTRAINT topology_turn_scope CHECK (turn_topology_batch_id IS NULL OR scope IS NULL);
CREATE INDEX topology_observations_turn_batch ON topology_observations(turn_topology_batch_id)
    WHERE turn_topology_batch_id IS NOT NULL;
ALTER TABLE service_mapping_versions
    ADD COLUMN turn_topology_batch_id uuid REFERENCES turn_topology_batches(id),
    ADD CONSTRAINT service_mapping_turn_candidate CHECK (
        turn_topology_batch_id IS NULL OR (status='candidate' AND scope IS NULL AND evidence_id IS NOT NULL)
    );
