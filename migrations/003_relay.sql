-- Inline deliveries can only be retried by the originating Gateway.
ALTER TABLE delivery ADD COLUMN relay boolean NOT NULL DEFAULT false;
DROP INDEX delivery_ready;
CREATE INDEX delivery_ready ON delivery(due_at,id)
    WHERE NOT relay AND status IN ('queued','sending');
