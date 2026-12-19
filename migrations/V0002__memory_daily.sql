-- The daily memory table (qits-3830): per service, deployed version and
-- container, the day's highest container.memory.peak, the limit in force and
-- the day's highest reading of each cumulative memory.events counter. The
-- telemetry ring keeps minutes; this keeps days, so a limit can be judged on
-- a service's peaks over the last ten days and more (rows older than the
-- retention are pruned, 35 days by default).
--
-- container_id is the cgroup's container (qits-system-go's sampler stamps
-- `container.id`): the counters are cumulative per container, so a day's
-- count is its reading minus the same container's reading the day before.

CREATE TABLE memory_daily (
  service_name text        NOT NULL,
  version      text        NOT NULL,
  container_id text        NOT NULL,
  day          date        NOT NULL,                -- UTC
  peak_bytes   bigint,                              -- max of container.memory.peak
  limit_bytes  bigint,                              -- container.memory.limit last seen; null: no limit
  limit_at     timestamptz,                         -- when that limit was read
  oom_kills    bigint      NOT NULL DEFAULT 0,      -- max of memory.events oom_kill
  limit_hits   bigint      NOT NULL DEFAULT 0,      -- max of memory.events max
  oom_events   bigint      NOT NULL DEFAULT 0,      -- max of memory.events oom
  updated_at   timestamptz NOT NULL,
  PRIMARY KEY (service_name, version, container_id, day)
);

CREATE INDEX memory_daily_day ON memory_daily (day);
