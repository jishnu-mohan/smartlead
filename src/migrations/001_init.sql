CREATE TABLE IF NOT EXISTS mailboxes (
  id            BIGINT  PRIMARY KEY,
  email_address TEXT    NOT NULL,
  hourly_limit  INT     NOT NULL DEFAULT 50,
  burst         INT     NOT NULL DEFAULT 0,            -- back-to-back sends allowed, reserved from hourly_limit
  supports_idempotency BOOLEAN NOT NULL DEFAULT true,  -- true: exactly-once, false: at-most-once
  next_slot_at  TIMESTAMPTZ                            -- rate-limit cursor: earliest next send
);

DO $$ BEGIN
  CREATE TYPE email_status AS ENUM
    ('pending', 'sending', 'sent', 'failed', 'dead', 'unknown', 'abandoned');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS scheduled_emails (
  id                  BIGSERIAL PRIMARY KEY,
  campaign_id         BIGINT       NOT NULL,
  mailbox_id          BIGINT       NOT NULL REFERENCES mailboxes(id),
  to_address          TEXT         NOT NULL,
  subject             TEXT         NOT NULL,
  body                TEXT         NOT NULL,
  scheduled_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
  status              email_status NOT NULL DEFAULT 'pending',
  attempts            INT          NOT NULL DEFAULT 0,
  max_attempts        INT          NOT NULL DEFAULT 3,
  next_attempt_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
  locked_by           TEXT,
  lease_expires_at    TIMESTAMPTZ,
  dispatch_started_at TIMESTAMPTZ,  -- set before the provider call; distinguishes never-sent from maybe-sent on recovery
  idempotency_key     TEXT         NOT NULL,
  provider_message_id TEXT,
  last_error          TEXT,
  created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_se_idem ON scheduled_emails (idempotency_key);
CREATE INDEX IF NOT EXISTS idx_se_claim ON scheduled_emails (next_attempt_at)
  WHERE status IN ('pending', 'unknown');
CREATE INDEX IF NOT EXISTS idx_se_reaper ON scheduled_emails (lease_expires_at)
  WHERE status = 'sending';
CREATE INDEX IF NOT EXISTS idx_se_mailbox ON scheduled_emails (mailbox_id);

-- Provider's idempotency store: a key is accepted at most once (PRIMARY KEY), fleet-wide.
CREATE TABLE IF NOT EXISTS provider_accepted (
  idempotency_key     TEXT        PRIMARY KEY,
  provider_message_id TEXT        NOT NULL,
  accepted_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Log of every physical send (both mailbox types); used to verify no-duplicate and the cap.
CREATE TABLE IF NOT EXISTS provider_sends (
  id                  BIGSERIAL   PRIMARY KEY,
  idempotency_key     TEXT        NOT NULL,
  mailbox_id          BIGINT      NOT NULL,
  provider_message_id TEXT        NOT NULL,
  sent_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ps_key ON provider_sends (idempotency_key);
CREATE INDEX IF NOT EXISTS idx_ps_mailbox_time ON provider_sends (mailbox_id, sent_at);
