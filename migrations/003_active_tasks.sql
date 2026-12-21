-- Keep active reads independent of the number of finished tasks. History uses tasks_tenant_history.
CREATE INDEX tasks_tenant_active ON tasks (cluster_id, tenant_id, id DESC) WHERE finished_at IS NULL;
