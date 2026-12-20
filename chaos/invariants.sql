-- Invariants for executions created since :'since'.
--   psql "$DATABASE_URL" -X -v since="$SINCE" -v expected=N -f chaos/invariants.sql
--
-- Must be 0: stuck, expected_completed (the shortfall of COMPLETED runs against :expected),
-- steps_without_exactly_one_success, history_gaps, timers_fired_twice, and the chaos-run checks
-- (cmd/chaos): unexpected_outcomes, payment_steps_without_one_charge, failed_orders_not_refunded,
-- completed_orders_refunded.
-- Reported, not checked: lease_expiries, tasks_redelivered (tasks with an expired attempt that ran
-- again), duplicate_payment_calls_absorbed (payment calls repeated with the same idempotency key).
SET client_min_messages = warning;
-- The chaos run's fake payment provider dumps its ledger here (cmd/chaos); other runs leave it empty.
CREATE TABLE IF NOT EXISTS chaos_charge (
  key text PRIMARY KEY, execution_id uuid NOT NULL, step text NOT NULL, amount int NOT NULL,
  state text NOT NULL, requests int NOT NULL);

WITH x AS (SELECT * FROM workflow_execution WHERE created_at >= :'since'),
pay AS ( -- the payment step of each chaos run that has one, and whether it completed
  SELECT x.id, x.def_name, x.status, s.step_id, s.status = 'COMPLETED' AS done
  FROM x JOIN step_execution s ON s.execution_id = x.id
  WHERE (x.def_name, s.step_id) IN (('chaos-refund', 'payout'), ('chaos-order', 'charge')))
SELECT
  (SELECT count(*) FROM x WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')) AS stuck,
  :expected - (SELECT count(*) FROM x WHERE status = 'COMPLETED') AS expected_completed,
  (SELECT count(*) FROM (
     SELECT t.id FROM task t JOIN x ON x.id = t.execution_id
     LEFT JOIN attempt a ON a.task_id = t.id AND a.result = 'COMPLETED'
     WHERE x.status = 'COMPLETED'
     GROUP BY t.id HAVING count(a.id) <> 1) bad) AS steps_without_exactly_one_success,
  (SELECT count(*) FROM (
     SELECT h.execution_id FROM history_event h JOIN x ON x.id = h.execution_id
     GROUP BY h.execution_id HAVING max(h.seq) <> count(*)) gaps) AS history_gaps,
  (SELECT count(*) FROM (
     SELECT 1 FROM history_event h JOIN x ON x.id = h.execution_id WHERE h.type = 'TIMER_FIRED'
     GROUP BY h.execution_id, h.data->>'step_id' HAVING count(*) > 1) twice) AS timers_fired_twice,
  -- a chaos order with fail_book must fail (and compensate); every other chaos run must complete
  (SELECT count(*) FROM x WHERE def_name LIKE 'chaos-%'
     AND status <> CASE WHEN (input->>'fail_book')::bool THEN 'FAILED' ELSE 'COMPLETED' END) AS unexpected_outcomes,
  -- money moved once per payment step: one ledger entry if the step completed, none if it never did
  (SELECT count(*) FROM pay LEFT JOIN (SELECT execution_id, step, count(*) AS n FROM chaos_charge GROUP BY 1, 2) c
       ON c.execution_id = pay.id AND c.step = pay.step_id
     WHERE coalesce(c.n, 0) <> CASE WHEN done THEN 1 ELSE 0 END) AS payment_steps_without_one_charge,
  (SELECT count(*) FROM pay LEFT JOIN chaos_charge c ON c.execution_id = pay.id AND c.step = 'charge' AND c.state = 'refunded'
     WHERE pay.def_name = 'chaos-order' AND pay.status = 'FAILED' AND pay.done AND c.key IS NULL) AS failed_orders_not_refunded,
  (SELECT count(*) FROM pay JOIN chaos_charge c ON c.execution_id = pay.id AND c.step = pay.step_id
     WHERE pay.status = 'COMPLETED' AND c.state <> 'charged') AS completed_orders_refunded,
  (SELECT count(*) FROM attempt a JOIN task t ON t.id = a.task_id JOIN x ON x.id = t.execution_id
     WHERE a.result = 'LEASE_EXPIRED') AS lease_expiries,
  (SELECT count(DISTINCT t.id) FROM attempt a JOIN task t ON t.id = a.task_id JOIN x ON x.id = t.execution_id
     WHERE a.result = 'LEASE_EXPIRED' AND t.attempts > a.attempt_no) AS tasks_redelivered,
  (SELECT coalesce(sum(c.requests - 1), 0) FROM chaos_charge c JOIN x ON x.id = c.execution_id) AS duplicate_payment_calls_absorbed;
