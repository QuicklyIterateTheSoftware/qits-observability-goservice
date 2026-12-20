-- The working set and first-seen time of the daily memory table (qits-3831).
--
-- ws_peak_bytes is the day's highest container.memory.anon (memory.stat anon,
-- sampled by qits-system-go every 60 s): the memory a service actually holds,
-- without the page cache that memory.peak counts and the kernel reclaims at
-- the limit. A memory limit is judged on it; peak_bytes stays for display.
--
-- first_seen is the earliest point time of any memory series for the row, so
-- a version's first sighting is known to the minute, not only by its day.
-- Rows written before this migration hold null in both.

ALTER TABLE memory_daily
  ADD COLUMN ws_peak_bytes bigint,       -- max of container.memory.anon
  ADD COLUMN first_seen    timestamptz;  -- min point time of the row's readings
