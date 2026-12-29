CREATE TABLE push_project (
 singleton bool PRIMARY KEY DEFAULT true CHECK(singleton),
 project_id uuid NOT NULL,
 next_send_ms bigint NOT NULL DEFAULT 0,
 paused_reason text
);
CREATE TABLE push_device (
 id uuid PRIMARY KEY,
 digest bytea NOT NULL UNIQUE,
 address text UNIQUE,
 platform text NOT NULL CHECK(platform IN ('android','ios')),
 generation bigint NOT NULL DEFAULT 1,
 state text NOT NULL DEFAULT 'active' CHECK(state IN ('active','suspended','revoked')),
 enabled bool NOT NULL DEFAULT true,
 locale text NOT NULL DEFAULT 'en',
 kinds jsonb NOT NULL,
 revision bigint NOT NULL DEFAULT 0,
 updated_at bigint NOT NULL,
 CHECK ((state='revoked')=(address IS NULL))
);
CREATE TABLE device_attempt (
 id uuid PRIMARY KEY,
 digest bytea NOT NULL,
 salt uuid NOT NULL,
 nonce_digest bytea NOT NULL,
 address text NOT NULL,
 platform text NOT NULL,
 rotation bool NOT NULL,
 expected_generation bigint NOT NULL,
 failures int NOT NULL DEFAULT 0,
 invalidated bool NOT NULL DEFAULT false,
 expires_at bigint NOT NULL,
 consumed_at bigint,
 device_id uuid REFERENCES push_device(id)
);
CREATE INDEX attempts_by_address ON device_attempt(address) WHERE consumed_at IS NULL;
CREATE INDEX attempts_by_digest ON device_attempt(digest);
CREATE INDEX attempts_gc ON device_attempt(expires_at);
CREATE TABLE subscription (
 id uuid PRIMARY KEY,
 device_id uuid NOT NULL REFERENCES push_device(id),
 digest bytea NOT NULL UNIQUE,
 enabled bool NOT NULL DEFAULT true,
 revision bigint NOT NULL DEFAULT 1,
 revoked_at bigint
);
CREATE INDEX subscriptions_by_device ON subscription(device_id) WHERE revoked_at IS NULL;
CREATE TABLE delivery (
 id uuid PRIMARY KEY,
 subscription_id uuid REFERENCES subscription(id),
 event_id uuid NOT NULL,
 kind text NOT NULL CHECK(kind IN ('verify','test','event')),
 event_type text,
 context text,
 suppressed bool NOT NULL,
 status text NOT NULL CHECK(status IN ('queued','sending','suppressed','expired','cancelled','waiting','accepted','failed','unknown')),
 expires_at bigint NOT NULL,
 created_at bigint NOT NULL,
 due_at bigint NOT NULL,
 attempts int NOT NULL DEFAULT 0,
 claim uuid,
 failure text,
 CHECK ((kind='verify')=(subscription_id IS NULL)),
 CHECK ((kind='event')=(event_type IS NOT NULL)),
 UNIQUE NULLS NOT DISTINCT(subscription_id,kind,event_id)
);
CREATE INDEX delivery_ready ON delivery(due_at,id) WHERE status IN ('queued','sending');
CREATE INDEX delivery_gc ON delivery(created_at);
CREATE TABLE expo_attempt (
 id uuid PRIMARY KEY,
 delivery_id uuid NOT NULL REFERENCES delivery(id) ON DELETE CASCADE,
 device_id uuid REFERENCES push_device(id),
 generation bigint NOT NULL,
 attempt_no int NOT NULL,
 status text NOT NULL,
 ticket text UNIQUE,
 error_class text,
 sent_at bigint NOT NULL,
 receipt_due bigint,
 receipt_claim uuid,
 CHECK (status<>'waiting' OR (receipt_due IS NOT NULL AND ticket IS NOT NULL)),
 UNIQUE(delivery_id,attempt_no)
);
CREATE INDEX receipts_ready ON expo_attempt(receipt_due) WHERE status='waiting';
CREATE TABLE rate_window (
 scope text NOT NULL,
 key_hash bytea NOT NULL,
 deadline bigint NOT NULL,
 used int NOT NULL,
 PRIMARY KEY(scope,key_hash)
);
CREATE INDEX rates_gc ON rate_window(deadline);
