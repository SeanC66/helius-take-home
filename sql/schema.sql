-- Token transfer index: ~30 days of transfers for a fixed set of mints.
--
-- Partitioned by slot range (one partition ≈ one day ≈ 400,000 slots at the ~216 ms/slot
-- measured on mainnet in Dec 2026; re-measure, slot time is not a protocol constant),
-- so the 30-day retention is a cheap DROP of the oldest partition instead of a
-- large DELETE that bloats the table.

CREATE TABLE token_transfers (
  slot              bigint        NOT NULL,
  signature         text          NOT NULL,
  ix_index          smallint      NOT NULL,  -- top-level instruction position
  inner_index       smallint      NOT NULL,  -- position within that instruction's CPIs; -1 = top-level
  mint              text          NOT NULL,
  source            text          NOT NULL,  -- token account (not wallet)
  destination       text          NOT NULL,
  source_owner      text,                    -- wallet that owns the token account
  destination_owner text,
  authority         text          NOT NULL,  -- signer that authorized the move (owner or delegate)
  amount            numeric(20,0) NOT NULL,  -- raw u64 base units; divide by 10^decimals for display
  decimals          smallint      NOT NULL,
  fee               numeric(20,0),           -- Token-2022 transfer fee, if any
  token_program     text          NOT NULL,
  kind              text          NOT NULL,  -- transfer | transferChecked | transferCheckedWithFee
  source_path       text          NOT NULL,  -- 'live' or 'backfill': useful when reconciling
  -- A signature can contain many transfers; (signature, ix_index, inner_index) identifies one.
  -- slot is included because Postgres requires the partition key in the primary key.
  PRIMARY KEY (slot, signature, ix_index, inner_index)
) PARTITION BY RANGE (slot);

CREATE INDEX ON token_transfers (mint, slot);
CREATE INDEX ON token_transfers (source_owner, slot);
CREATE INDEX ON token_transfers (destination_owner, slot);

-- Block times, keyed by slot. Live rows get theirs from Laserstream block-meta updates,
-- backfill rows from getBlock. Kept separate so a transfer row never waits on its block time.
CREATE TABLE slot_times (
  slot       bigint PRIMARY KEY,
  block_time timestamptz
);

-- Live consumer resume point. Updated in the same DB transaction as the rows it covers.
CREATE TABLE checkpoints (
  stream     text PRIMARY KEY,
  slot       bigint      NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- Backfill work queue: slot ranges claimed by workers with SKIP LOCKED.
CREATE TABLE backfill_ranges (
  id          bigserial PRIMARY KEY,
  start_slot  bigint NOT NULL,
  end_slot    bigint NOT NULL,              -- inclusive
  status      text   NOT NULL DEFAULT 'pending',  -- pending | running | done | failed
  attempts    int    NOT NULL DEFAULT 0,
  claimed_by  text,
  claimed_at  timestamptz,
  last_error  text,
  reason      text   NOT NULL DEFAULT 'initial',  -- initial | gap | reconcile
  UNIQUE (start_slot, end_slot, reason)
);

-- Dead letters: transactions involving a tracked mint that the decoder could not decode.
-- Written instead of crashing, so one odd transaction can't stall the pipeline; alert on new rows.
CREATE TABLE decode_errors (
  signature   text   NOT NULL,
  slot        bigint NOT NULL,
  error       text   NOT NULL,
  source_path text   NOT NULL,   -- live | backfill
  seen        timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (signature, source_path)
);

-- Slots that getBlocks listed but getBlock would not return (after retries).
CREATE TABLE missing_slots (
  slot   bigint PRIMARY KEY,
  error  text NOT NULL,
  seen   timestamptz NOT NULL DEFAULT now()
);

-- Partition management. Both entrypoints call ensure_partition for every day they are about to
-- write (live: from its resume slot to two days ahead, re-checked hourly; backfill: per claimed
-- range), so a missed cron run can't stop ingestion. Retention still needs a daily job (below).
CREATE OR REPLACE FUNCTION ensure_partition(day_start bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  slots_per_day constant bigint := 400000;
  lo bigint := (day_start / slots_per_day) * slots_per_day;
BEGIN
  -- Several workers (or live + backfill) can reach a new day at the same moment, and
  -- IF NOT EXISTS isn't race-safe: treat "someone else just created it" as success.
  BEGIN
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS token_transfers_%s PARTITION OF token_transfers FOR VALUES FROM (%s) TO (%s)',
      lo, lo, lo + slots_per_day);
  EXCEPTION WHEN duplicate_table OR unique_violation THEN
    NULL;
  END;
END $$;
-- Retention: DROP TABLE token_transfers_<lo> for partitions whose upper bound is older than
-- (current slot - 31 days of slots). Dropping a partition is instant and leaves no bloat.
