-- Skip policies probe an ordered prefix for each feasible whole-GPU demand.
-- Strict FIFO still needs tasks_queued_order, regardless of demand.
CREATE INDEX tasks_queued_demand ON tasks (cluster_id, gpus, id) WHERE status = 'QUEUED';
