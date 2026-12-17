CREATE TABLE cluster (
    id text PRIMARY KEY CHECK (id <> ''),
    generation uuid NOT NULL DEFAULT gen_random_uuid(),
    policy text NOT NULL DEFAULT 'skip-best' CHECK (policy IN ('skip-best', 'skip-first', 'strict-best')),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0)
);

CREATE TABLE operations (
    cluster_id text NOT NULL REFERENCES cluster (id),
    tenant_id text NOT NULL CHECK (tenant_id <> ''),
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    seq bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    key uuid NOT NULL,
    kind text NOT NULL CHECK (kind <> ''),
    payload_version integer NOT NULL DEFAULT 1 CHECK (payload_version > 0),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    state text NOT NULL DEFAULT 'PENDING',
    result jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at timestamptz,
    PRIMARY KEY (cluster_id, tenant_id, id),
    UNIQUE (cluster_id, tenant_id, key),
    CHECK ((tenant_id = 'system') = (kind = 'configure')),
    CHECK (
        (state = 'PENDING' AND result IS NULL AND resolved_at IS NULL)
        OR
        (state IN ('APPLIED', 'REJECTED') AND result IS NOT NULL AND resolved_at IS NOT NULL
         AND (jsonb_typeof(result -> 'body') = 'object') IS TRUE
         AND (CASE state
             WHEN 'APPLIED' THEN result -> 'statusCode' IN ('200'::jsonb, '201'::jsonb)
             WHEN 'REJECTED' THEN result -> 'statusCode' IN ('404'::jsonb, '409'::jsonb)
         END) IS TRUE)
    )
);

CREATE INDEX operations_pending_order ON operations (cluster_id, seq) WHERE state = 'PENDING';
CREATE INDEX operations_pending_age ON operations (cluster_id, tenant_id, created_at) WHERE state = 'PENDING';

CREATE TABLE nodes (
    cluster_id text NOT NULL REFERENCES cluster (id),
    name text NOT NULL CHECK (name <> ''),
    PRIMARY KEY (cluster_id, name)
);

CREATE TABLE gpu_slots (
    cluster_id text NOT NULL,
    node text NOT NULL,
    slot integer NOT NULL CHECK (slot >= 0),
    PRIMARY KEY (cluster_id, node, slot),
    FOREIGN KEY (cluster_id, node) REFERENCES nodes (cluster_id, name)
);

CREATE TABLE tasks (
    cluster_id text NOT NULL,
    tenant_id text NOT NULL CHECK (tenant_id <> 'system'),
    id bigint GENERATED ALWAYS AS IDENTITY,
    submit_operation_id uuid NOT NULL,
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 64 AND name !~ U&'[\0001-\001F\007F-\009F]'),
    gpus integer NOT NULL CHECK (gpus > 0),
    duration_seconds integer CHECK (duration_seconds BETWEEN 1 AND 86400),
    status text NOT NULL DEFAULT 'QUEUED',
    node text,
    created_at timestamptz NOT NULL,
    started_at timestamptz,
    deadline_at timestamptz,
    finished_at timestamptz,
    PRIMARY KEY (cluster_id, id),
    UNIQUE (cluster_id, id, node, status),
    UNIQUE (cluster_id, tenant_id, submit_operation_id),
    FOREIGN KEY (cluster_id, tenant_id, submit_operation_id) REFERENCES operations (cluster_id, tenant_id, id),
    FOREIGN KEY (cluster_id, node) REFERENCES nodes (cluster_id, name),
    CHECK ((node IS NULL) = (started_at IS NULL)),
    CHECK (
        (status = 'QUEUED' AND started_at IS NULL AND finished_at IS NULL)
        OR (status = 'RUNNING' AND started_at IS NOT NULL AND finished_at IS NULL)
        OR (status = 'COMPLETED' AND started_at IS NOT NULL AND finished_at IS NOT NULL)
        OR (status = 'CANCELED' AND finished_at IS NOT NULL)
    ),
    CHECK (
        ((started_at IS NULL OR duration_seconds IS NULL) AND deadline_at IS NULL)
        OR (started_at IS NOT NULL AND duration_seconds IS NOT NULL AND deadline_at IS NOT NULL
            AND deadline_at = started_at + make_interval(secs => duration_seconds))
    ),
    CHECK (started_at IS NULL OR created_at <= started_at),
    CHECK (finished_at IS NULL OR coalesce(started_at, created_at) <= finished_at)
);

CREATE INDEX tasks_queued_order ON tasks (cluster_id, id) WHERE status = 'QUEUED';
CREATE INDEX tasks_running_deadline ON tasks (cluster_id, deadline_at) WHERE status = 'RUNNING' AND deadline_at IS NOT NULL;
CREATE INDEX tasks_tenant_history ON tasks (cluster_id, tenant_id, id DESC);

CREATE TABLE allocations (
    cluster_id text NOT NULL,
    node text NOT NULL,
    slot integer NOT NULL,
    task_id bigint NOT NULL,
    task_status text NOT NULL DEFAULT 'RUNNING' CHECK (task_status = 'RUNNING'),
    PRIMARY KEY (cluster_id, node, slot),
    FOREIGN KEY (cluster_id, node, slot) REFERENCES gpu_slots (cluster_id, node, slot),
    FOREIGN KEY (cluster_id, task_id, node, task_status) REFERENCES tasks (cluster_id, id, node, status)
);

CREATE INDEX allocations_task ON allocations (cluster_id, task_id);

INSERT INTO cluster (id) VALUES ('local');
INSERT INTO nodes (cluster_id, name) VALUES ('local', 'node-a'), ('local', 'node-b');
INSERT INTO gpu_slots (cluster_id, node, slot)
SELECT 'local', spec.name, generate_series(0, spec.last_slot)
FROM (VALUES ('node-a', 3), ('node-b', 1)) AS spec(name, last_slot);
