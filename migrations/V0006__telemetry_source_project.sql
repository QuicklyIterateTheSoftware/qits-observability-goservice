-- The project a workspace's source belongs to (qits-5124), as its id: who may
-- read the source is decided by it. Empty for a service's source, for a source
-- stored before this column was there, and for a workspace whose records named
-- different projects; such a workspace is shown to nobody bound to a project.
ALTER TABLE telemetry_ring_state ADD COLUMN project_id text NOT NULL DEFAULT '';
