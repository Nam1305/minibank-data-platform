CREATE TABLE IF NOT EXISTS customers (
    customer_id integer PRIMARY KEY,
    address text NOT NULL,
    city text NOT NULL,
    state text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS cards (
    customer_id integer NOT NULL REFERENCES customers,
    card_index integer NOT NULL,
    brand text NOT NULL,
    card_type text NOT NULL,
    opened_on date NOT NULL,
    credit_limit numeric NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, card_index)
);

CREATE TABLE IF NOT EXISTS bank_accounts (
    bank_id text NOT NULL,
    account_id text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (bank_id, account_id)
);

CREATE TABLE IF NOT EXISTS transfers (
    event_id uuid PRIMARY KEY,
    event_time timestamptz NOT NULL,
    emitted_at timestamptz NOT NULL,
    from_bank text NOT NULL,
    from_account text NOT NULL,
    to_bank text NOT NULL,
    to_account text NOT NULL,
    amount_paid numeric NOT NULL,
    payment_currency text NOT NULL,
    amount_received numeric NOT NULL,
    receiving_currency text NOT NULL,
    payment_format text NOT NULL,
    FOREIGN KEY (from_bank, from_account) REFERENCES bank_accounts,
    FOREIGN KEY (to_bank, to_account) REFERENCES bank_accounts
);

CREATE OR REPLACE FUNCTION touch_source_updated_at()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER customers_updated_at BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION touch_source_updated_at();

CREATE OR REPLACE TRIGGER cards_updated_at BEFORE UPDATE ON cards
    FOR EACH ROW EXECUTE FUNCTION touch_source_updated_at();

CREATE OR REPLACE TRIGGER bank_accounts_updated_at BEFORE UPDATE ON bank_accounts
    FOR EACH ROW EXECUTE FUNCTION touch_source_updated_at();

-- Replay bookkeeping, not a source table. It stops a rerun from reopening closed cards.
CREATE SCHEMA IF NOT EXISTS minibank_replay;

CREATE TABLE IF NOT EXISTS minibank_replay.closed_cards (
    customer_id integer NOT NULL,
    card_index integer NOT NULL,
    PRIMARY KEY (customer_id, card_index)
);
