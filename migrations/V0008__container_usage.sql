-- What each container uses, as nodes-control measures it on every node
-- (nodes-146): one row per container, its newest reading and what it reached so
-- far, with whose it is as one pair of kind and id. A row goes a day after its
-- last reading, so containers that come and go do not add up. A figure that is
-- not known is null, never 0.
CREATE TABLE container_usage (
  container_id    text             PRIMARY KEY,
  owner_kind      text             NOT NULL,  -- deployment, workspace, release, other, unknown
  owner_id        text             NOT NULL,
  node            text             NOT NULL,
  name            text             NOT NULL,
  version         text             NOT NULL,  -- of a deployment; '' otherwise
  running         boolean          NOT NULL,
  first_seen      timestamptz      NOT NULL,
  seen_at         timestamptz      NOT NULL,  -- when the newest figures were read
  usage_bytes     bigint,                     -- memory.current, with the files Linux only keeps
  anon_bytes      bigint,                     -- the working set
  file_bytes      bigint,
  in_use_bytes    bigint,                     -- usage less active_file and inactive_file
  limit_bytes     bigint,                     -- null: none, or not known
  peak_bytes      bigint,                     -- memory.peak, highest
  anon_peak_bytes bigint,                     -- highest of the readings every 5 s
  in_use_peak_bytes bigint,
  oom_kills       bigint           NOT NULL,
  limit_hits      bigint           NOT NULL,
  oom_events      bigint           NOT NULL,
  cpu_seconds     double precision,           -- all of it since the container started
  cpu_cores       double precision,           -- on average between the last two readings
  disk_read_bytes bigint,
  disk_write_bytes bigint
);
CREATE INDEX container_usage_owner ON container_usage (owner_kind, owner_id);
CREATE INDEX container_usage_seen ON container_usage (seen_at);

-- What each whole machine uses, read at the same moments.
CREATE TABLE node_usage (
  node               text             PRIMARY KEY,
  seen_at            timestamptz      NOT NULL,
  cores              bigint,
  cpu_seconds        double precision,
  cpu_cores          double precision,        -- used, on average between the last two readings
  memory_total_bytes bigint,
  memory_used_bytes  bigint,
  disk_read_bytes    bigint,                  -- since the machine started
  disk_write_bytes   bigint
);
