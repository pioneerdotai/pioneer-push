-- Existing v1 schemas may have stored client-provided titles. Never copy them.
ALTER TABLE delivery DROP COLUMN context;
DROP INDEX delivery_gc;
CREATE INDEX delivery_gc ON delivery(expires_at) WHERE status <> 'waiting';
