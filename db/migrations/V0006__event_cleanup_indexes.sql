CREATE INDEX outbox_published_idx ON outbox (published_at, event_id)
    WHERE published_at IS NOT NULL;
CREATE INDEX processed_events_age_idx ON processed_events (processed_at, event_id);
