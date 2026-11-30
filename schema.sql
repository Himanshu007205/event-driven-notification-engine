CREATE TABLE templates(name text PRIMARY KEY, body text NOT NULL);
INSERT INTO templates VALUES ('order_confirm','Hi {{ name }}, your order {{ order_id }} is confirmed. Amount: {{ amount }}.'),('welcome','Welcome, {{ name }}!'),('otp','Hi {{ name }}, your verification code is {{ code }}.');
CREATE TABLE jobs(id uuid PRIMARY KEY, idem text UNIQUE NOT NULL, payload jsonb NOT NULL, message text NOT NULL, channel text NOT NULL, priority integer NOT NULL, status text NOT NULL DEFAULT 'queued', attempts integer NOT NULL DEFAULT 0, due timestamptz NOT NULL DEFAULT now(), created_at timestamptz NOT NULL DEFAULT now(), delivered_at timestamptz, last_error text);
CREATE INDEX ready ON jobs(channel,priority,created_at) WHERE status='ready';
CREATE TABLE outbox(seq bigserial PRIMARY KEY, job uuid REFERENCES jobs, topic text NOT NULL);
CREATE TABLE audit(seq bigserial PRIMARY KEY, job uuid REFERENCES jobs, event text NOT NULL, at timestamptz DEFAULT clock_timestamp());
CREATE TABLE receipts(job uuid PRIMARY KEY REFERENCES jobs, channel text NOT NULL, accepted_at timestamptz DEFAULT clock_timestamp());
