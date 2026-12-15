-- A withdrawn source event stays withdrawn: a deliver command for it that
-- arrives later (late or replayed) must create nothing, so the withdrawal is
-- kept as a row rather than inferred from the absence of notifications. The
-- row names the source event and who withdrew it, never a recipient or the
-- producer's payload. Rows are never purged: forgetting one would let a
-- replayed deliver resurrect what was withdrawn.
CREATE TABLE withdrawn_source_events (
    source_event_id UUID PRIMARY KEY,
    command_id      UUID NOT NULL,
    correlation_id  UUID NOT NULL,
    actor_kind      TEXT NOT NULL,
    actor_id        UUID NOT NULL,
    withdrawn_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE withdrawn_source_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE withdrawn_source_events FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS withdrawn_source_events_ingest_write ON withdrawn_source_events;
CREATE POLICY withdrawn_source_events_ingest_write ON withdrawn_source_events
    TO svc_notifier_ingest
    USING (true)
    WITH CHECK (true);

-- SELECT: the deliver path checks for a withdrawal; INSERT: the withdraw path
-- records one. No UPDATE, no DELETE: a withdrawal is final.
GRANT SELECT, INSERT ON withdrawn_source_events TO svc_notifier_ingest;

-- The withdraw path deletes the notifications of the source event, for every
-- recipient, through the existing notifications_ingest_write policy
-- (USING (true)). DELETE … RETURNING reads the rows it deletes, which the
-- SELECT granted in 0001 already covers.
GRANT DELETE ON notifications TO svc_notifier_ingest;
