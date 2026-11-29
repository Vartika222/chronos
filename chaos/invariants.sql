-- Invariants for executions created since :'since'. Every column except lease_expiries must be 0
-- (expected_completed is the shortfall against :expected).
SELECT
  (SELECT count(*) FROM workflow_execution
    WHERE created_at >= :'since' AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')) AS stuck,
  :expected - (SELECT count(*) FROM workflow_execution
    WHERE created_at >= :'since' AND status = 'COMPLETED') AS expected_completed,
  (SELECT count(*) FROM (
     SELECT t.id FROM task t JOIN workflow_execution x ON x.id = t.execution_id
     LEFT JOIN attempt a ON a.task_id = t.id AND a.result = 'COMPLETED'
     WHERE x.created_at >= :'since' AND x.status = 'COMPLETED'
     GROUP BY t.id HAVING count(a.id) <> 1) bad) AS steps_without_exactly_one_success,
  (SELECT count(*) FROM (
     SELECT h.execution_id FROM history_event h JOIN workflow_execution x ON x.id = h.execution_id
     WHERE x.created_at >= :'since'
     GROUP BY h.execution_id HAVING max(h.seq) <> count(*)) gaps) AS history_gaps,
  (SELECT count(*) FROM attempt a JOIN task t ON t.id = a.task_id JOIN workflow_execution x ON x.id = t.execution_id
    WHERE x.created_at >= :'since' AND a.result = 'LEASE_EXPIRED') AS lease_expiries;
