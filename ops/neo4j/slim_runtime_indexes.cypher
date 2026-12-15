// Existing warehouse runtime databases: build replacements before removing
// retired ordinary indexes. Identity constraints and LOOKUP indexes stay intact.
// Keep numeric robot-id C indexes: existing C readers may still use them.
CREATE INDEX warehouse_runtime_dispatch_run_tick IF NOT EXISTS
FOR (n:DispatchState) ON (n.run_id, n.tick);

CREATE INDEX warehouse_runtime_event_run_task_tick IF NOT EXISTS
FOR (n:RuntimeEvent) ON (n.run_id, n.task_id, n.tick);

CREATE INDEX query_c_event_node_tick IF NOT EXISTS
FOR (n:RuntimeEvent) ON (n.run_id, n.robot_node_id, n.tick);

CALL db.awaitIndexes(300);

DROP INDEX warehouse_runtime_assist_run IF EXISTS;
DROP INDEX warehouse_runtime_dispatch_run_seq IF EXISTS;
DROP INDEX warehouse_runtime_handoff_run_tick IF EXISTS;
DROP INDEX warehouse_runtime_ownership_run_task_tick IF EXISTS;
DROP INDEX warehouse_runtime_robot_run_tick IF EXISTS;
DROP INDEX warehouse_runtime_event_run_task IF EXISTS;
DROP INDEX query_c_robot_run_id IF EXISTS;

SHOW INDEXES
YIELD name, type, labelsOrTypes, properties, state, owningConstraint
RETURN name, type, labelsOrTypes, properties, state, owningConstraint
ORDER BY name;
