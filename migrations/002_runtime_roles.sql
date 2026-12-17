DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'platform_api') THEN
        CREATE ROLE platform_api NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'platform_configure') THEN
        CREATE ROLE platform_configure NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'platform_worker') THEN
        CREATE ROLE platform_worker NOLOGIN;
    END IF;
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO platform_api, platform_configure, platform_worker', current_schema());
END
$$;

GRANT SELECT ON cluster, nodes, gpu_slots, tasks, allocations TO platform_api, platform_worker;
GRANT SELECT ON cluster TO platform_configure;
GRANT SELECT ON operations TO platform_api, platform_configure, platform_worker;
GRANT INSERT (cluster_id, tenant_id, key, kind, payload) ON operations TO platform_api, platform_configure;
GRANT UPDATE (state, result, resolved_at) ON operations TO platform_worker;
GRANT UPDATE (policy, revision) ON cluster TO platform_worker;
GRANT INSERT (cluster_id, tenant_id, submit_operation_id, name, gpus, duration_seconds, status, created_at) ON tasks TO platform_worker;
GRANT UPDATE (status, node, started_at, deadline_at, finished_at) ON tasks TO platform_worker;
GRANT INSERT, DELETE ON allocations TO platform_worker;

ALTER TABLE operations ENABLE ROW LEVEL SECURITY;

CREATE POLICY operations_api_read ON operations FOR SELECT TO platform_api
    USING (tenant_id <> 'system');
CREATE POLICY operations_api_accept ON operations FOR INSERT TO platform_api
    WITH CHECK (tenant_id <> 'system' AND kind IN ('submit', 'complete', 'cancel'));
CREATE POLICY operations_configure_read ON operations FOR SELECT TO platform_configure
    USING (tenant_id = 'system' AND kind = 'configure');
CREATE POLICY operations_configure_accept ON operations FOR INSERT TO platform_configure
    WITH CHECK (tenant_id = 'system' AND kind = 'configure');
CREATE POLICY operations_worker_read ON operations FOR SELECT TO platform_worker
    USING (true);
CREATE POLICY operations_worker_resolve ON operations FOR UPDATE TO platform_worker
    USING (state = 'PENDING') WITH CHECK (state IN ('APPLIED', 'REJECTED'));
