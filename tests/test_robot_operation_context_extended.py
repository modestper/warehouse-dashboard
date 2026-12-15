"""V4 observation semantics, dependency resolution, and result bounds."""
from dataclasses import replace
import unittest

from backend.robot_operation_context import (
    CATALOG_VERSION, ContextOptions, DEFAULT_PARAMS, EXTENDED_SCOPES, QUERIES,
    execute_context, normalize_rows, select_queries,
)
from tests.test_robot_operation_context import FakeTransaction, basis_row, pool_row


class ExtendedContextTests(unittest.TestCase):
    def normalize(self, qid, rows, **params):
        return normalize_rows(QUERIES[qid], rows,
            {**DEFAULT_PARAMS, 't':20, 'robot_id':1, **params}, basis_row())

    def test_catalog_and_new_packs_preserve_old_core_and_resolve_task_dependencies(self):
        self.assertEqual(CATALOG_VERSION, 'warehouse-operation-context-v4')
        self.assertEqual(tuple(QUERIES), tuple(f'w{i}' for i in range(28)))
        self.assertEqual([q.id for q in select_queries('core')[0]], ['w0','w5'])
        queries,automatic=select_queries('task_history')
        self.assertEqual([q.id for q in queries], ['w0','w1','w17','w26'])
        self.assertEqual(automatic, {'w1'})
        self.assertEqual([q.id for q in select_queries('w17,w26', explicit_tasks=True)[0]], ['w0','w17','w26'])
        self.assertEqual([q.id for q in select_queries('fleet_overview')[0]], ['w0','w14','w15','w16'])
        self.assertEqual(len(select_queries('w14-w27')[0]), 16)  # Includes automatic w0/w1.

    def test_new_task_queries_are_skipped_without_observed_task_ids(self):
        runner=FakeTransaction([[basis_row()], [pool_row(pending_json='[]')]])
        _,records=execute_context(runner, ContextOptions('run-a', selection='w17,w26'))
        self.assertEqual([r['status'] for r in records], ['ok','ok','skipped','skipped'])
        self.assertEqual([r['reason'] for r in records[2:]], ['no_observed_task_ids']*2)
        self.assertEqual(len(runner.calls), 2)

    def test_all_new_window_queries_obey_empty_window_guard(self):
        anchor=basis_row(t=0,published_tick=0,
            step=dict(tick=0,complete=True,expected_robot_count=3,received_robot_count=3,elapsed=0))
        for qid in list(EXTENDED_SCOPES):
            if 'from_tick' not in QUERIES[qid].required_params:
                continue
            with self.subTest(qid=qid):
                runner=FakeTransaction([[anchor]])
                _,records=execute_context(runner, ContextOptions('run-a', selection=qid, tick=0, task_ids=('T',)))
                self.assertEqual(records[-1]['reason'], 'empty_history_window')
                self.assertEqual(len(runner.calls),1)

    def test_fleet_missing_samples_are_not_counted_as_fresh_or_idle(self):
        rows=[dict(stage='idle',robot_count=2,sampled_count=2,fresh_count=2),
              dict(stage=None,robot_count=1,sampled_count=0,fresh_count=0)]
        quality=self.normalize('w14',rows)
        self.assertIn('fleet_contains_missing_or_stale_samples',quality['warnings'])
        self.assertIsNone(rows[1]['stage'])
        self.assertEqual(rows[1]['sampled_count'],0)
        self.assertNotIn('fleet_count_differs_from_step',quality['warnings'])

    def test_energy_ranking_marks_invalid_battery_and_bounds_returned_rows(self):
        rows=[dict(robot_id=1,battery=True,state_fresh=True),
              dict(robot_id=2,battery=101,state_fresh=False),
              dict(robot_id=3,battery=80,state_fresh=True)]
        quality=self.normalize('w15',rows,result_fetch_limit=3)
        self.assertEqual(len(rows),2)
        self.assertTrue(quality['truncated']['rows'])
        self.assertIn('peer_battery:1',quality['missing_fields'])
        self.assertIn('peer_battery:2',quality['missing_fields'])
        self.assertIn('battery_ranking_contains_stale_samples',quality['warnings'])

    def test_coordinate_distance_is_not_a_route_and_stale_samples_stay_marked(self):
        quality=self.normalize('w16',[dict(robot_id=2,distance_m=5,state_fresh=True,self_state_fresh=False)])
        self.assertIn('not_traversable_route',quality['scope'])
        self.assertIn('distance_uses_stale_coordinate_samples',quality['warnings'])

    def test_assignment_event_limit_keeps_sentinel_truncation_explicit(self):
        rows=[dict(requested_task_id='T',assignment_events=[{'tick':i} for i in range(3)])]
        quality=self.normalize('w17',rows,event_fetch_limit=3)
        self.assertEqual(rows[0]['returned_assignment_event_count'],2)
        self.assertTrue(quality['truncated']['assignment_events'])

    def test_task_transition_same_tick_and_sample_truncation_are_ambiguous(self):
        rows=[dict(sample_count=2,fetched_sample_count=3,transitions=[
            dict(from_tick=10,through_tick=10,from_task_id='A',to_task_id='B')])]
        quality=self.normalize('w18',rows,state_fetch_limit=3)
        self.assertTrue(quality['truncated']['state_samples'])
        self.assertIn('task_field_change_order_ambiguous',quality['warnings'])
        self.assertEqual(rows[0]['observed_task_field_change_count'],1)

    def test_single_motion_sample_preserves_unknown_path_length(self):
        rows=[dict(sample_count=1,fetched_sample_count=1,valid_segment_count=0,
                   sampled_path_length_m=None,max_segment_distance_m=None,max_gap_ticks=None)]
        quality=self.normalize('w19',rows)
        self.assertIsNone(rows[0]['sampled_path_length_m'])
        self.assertIn('insufficient_state_samples_for_transitions',quality['warnings'])
        self.assertIn('not_actual_travel_distance',quality['scope'])

    def test_soc_changes_are_observations_not_energy_consumption(self):
        rows=[dict(sample_count=3,fetched_sample_count=3,valid_segment_count=1,
                   observed_soc_drop=5,observed_soc_gain=0)]
        quality=self.normalize('w20',rows)
        self.assertIn('include_corrections_not_energy_consumption',quality['scope'])
        self.assertIn('missing_coordinates_or_soc_or_positive_tick_gaps',quality['warnings'])

    def test_empty_event_result_preserves_observation_scope(self):
        for qid in ['w21','w22','w23','w26']:
            with self.subTest(qid=qid):
                quality=self.normalize(qid,[])
                self.assertEqual(quality['scope'],EXTENDED_SCOPES[qid])
                self.assertIn('result_not_observed',quality['missing_fields'])

    def test_malformed_queue_json_stays_unknown_not_zero(self):
        rows=[dict(observed_tick=10,commit_seq=10,pending_json='broken',active_jobs_json='[]'),
              dict(observed_tick=5,commit_seq=5,pending_json='[]',active_jobs_json='[]')]
        quality=self.normalize('w24',rows)
        self.assertIsNone(rows[0]['observed_pending_count'])
        self.assertEqual(rows[1]['observed_pending_count'],0)
        self.assertIsNone(quality['observed_pending_delta'])

    def test_queue_change_uses_recorded_endpoints_and_flags_snapshot_cap(self):
        import json
        rows=[dict(observed_tick=10,commit_seq=10,pending_json=json.dumps([{}]*200),active_jobs_json='[]'),
              dict(observed_tick=5,commit_seq=5,pending_json='[{}]',active_jobs_json='[]')]
        quality=self.normalize('w24',rows)
        self.assertEqual(quality['observed_pending_delta'],199)
        self.assertTrue(quality['truncated']['pending_possible'])

    def test_dispatch_jobs_use_explicit_integer_identity_and_do_not_claim_authorization(self):
        rows=[dict(has_snapshot=True,snapshot_fresh=False,active_jobs_json='''[
          {"robot_id":1,"task_id":"own"},{"robot_id":2,"task_id":"other"},
          {"robot_id":true,"task_id":"invalid"},{"task_id":"unknown"}]''',
          robots_json='{"count":2,"stage_counts":{"idle":1}}')]
        quality=self.normalize('w25',rows)
        self.assertEqual([job['task_id'] for job in rows[0]['matching_jobs']],['own'])
        self.assertEqual(rows[0]['jobs_without_usable_robot_identity'],2)
        self.assertEqual(rows[0]['fleet_robot_summary']['count'],2)
        self.assertIn('dispatch_snapshot_not_fresh',quality['warnings'])
        self.assertIn('not_current_job_authorization',quality['scope'])

    def test_missing_dispatch_fleet_summary_stays_unknown(self):
        rows=[dict(has_snapshot=True,snapshot_fresh=True,active_jobs_json='[]',robots_json=None)]
        quality=self.normalize('w25',rows)
        self.assertIsNone(rows[0]['fleet_robot_summary'])
        self.assertIn('fleet_robot_count_in_dispatch_snapshot',quality['missing_fields'])

    def test_handoff_participants_and_missing_stat_fields_remain_unknown(self):
        quality=self.normalize('w26',[dict(donor_id=1,receiver_id=None)])
        self.assertIn('handoff_participant_identity_not_recorded',quality['warnings'])
        rows=[dict(counts_json=None,metrics_json='{}',writer_errors=None)]
        quality=self.normalize('w27',rows)
        self.assertIsNone(rows[0]['counts'])
        self.assertIsNone(rows[0]['writer_errors'])
        self.assertEqual(rows[0]['metrics'],{})
        self.assertIn('counts_json',quality['missing_fields'])


if __name__=='__main__':
    unittest.main()
