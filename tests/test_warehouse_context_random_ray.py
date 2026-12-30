"""Offline target generation and Ray scheduling checks for both random modes."""
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch


if os.environ.get('WAREHOUSE_RANDOM_STAGING_DIR'):
    # Load reviewable staged files before copying them into the other workspace.
    import scripts.random
    stage = Path(os.environ['WAREHOUSE_RANDOM_STAGING_DIR'])
    for name in ('_random_ray', 'warehouse_llm_context_queries_ray', 'single_queries_ray'):
        qualified = 'scripts.random.' + name
        spec = importlib.util.spec_from_file_location(qualified, stage / (name + '.py'))
        module = importlib.util.module_from_spec(spec)
        sys.modules[qualified] = module
        spec.loader.exec_module(module)

from backend.robot_operation_context import ContextOptions
from scripts.random import _random_ray as common
from scripts.random import warehouse_llm_context_queries_ray as per_robot
from scripts.random import single_queries_ray as total
from tests.test_warehouse_context_ray import FakeRay
from tests.test_warehouse_context_multiprocess import make_stub_driver


class RandomTargetTests(unittest.TestCase):
    def test_per_robot_repeat_keeps_original_robot_order_and_counts(self):
        args, options, ids = per_robot.parse_args([
            '--run-id', 'r', '--robot-ids', '2,17,99', '--repeat', '20', '--max-tick', '7', '--seed', '42',
        ])
        jobs = list(common.iter_random_jobs(options, ids, args))
        self.assertEqual(len(jobs), 60)
        self.assertEqual([opt.robot_id for opt, _, _ in jobs], [2, 17, 99] * 20)
        self.assertEqual([index for _, index, _ in jobs], list(range(60)))
        self.assertEqual({(opt.robot_id, repeat) for opt, _, repeat in jobs},
                         {(rid, repeat) for rid in ids for repeat in range(20)})
        self.assertEqual({opt.tick for opt, _, _ in jobs}, set(range(1, 8)))
        self.assertIsNone(options.tick)
        self.assertEqual(jobs, list(common.iter_random_jobs(options, ids, args)))

    def test_total_repeat_is_independent_of_robot_and_worker_count(self):
        args, options, ids = total.parse_args([
            '--run-id', 'r', '--max-workers', '1', '--repeat', '20', '--seed', '42',
        ])
        jobs = list(common.iter_random_jobs(options, ids, args))
        self.assertIsNone(ids)
        self.assertEqual(len(jobs), 20)
        self.assertEqual([index for _, index, _ in jobs], list(range(20)))
        self.assertGreater(len({opt.robot_id for opt, _, _ in jobs}), 1)
        self.assertTrue(all(1 <= opt.robot_id <= args.max_agent_id and 1 <= opt.tick <= args.max_tick
                            for opt, _, _ in jobs))

    def test_single_mode_samples_both_bounds_and_can_repeat_targets(self):
        args, options, ids = total.parse_args([
            '--run-id', 'r', '--max-agent-id', '3', '--max-tick', '7', '--repeat', '100', '--seed', '42',
        ])
        jobs = list(common.iter_random_jobs(options, ids, args))
        self.assertEqual({opt.robot_id for opt, _, _ in jobs}, {1, 2, 3})
        self.assertEqual({opt.tick for opt, _, _ in jobs}, set(range(1, 8)))
        args.max_agent_id = args.max_tick = 1
        self.assertEqual({(opt.robot_id, opt.tick) for opt, _, _ in common.iter_random_jobs(options, ids, args)}, {(1, 1)})

    def test_file_constants_and_tick_aliases_control_sampling(self):
        with patch.object(per_robot, 'MAX_TICK', 7):
            self.assertEqual(per_robot.parse_args(['--run-id', 'r'])[0].max_tick, 7)
        with patch.object(total, 'MAX_AGENT_ID', 3), patch.object(total, 'MAX_TICK', 7):
            args, _, _ = total.parse_args(['--run-id', 'r'])
        self.assertEqual((args.max_agent_id, args.max_tick), (3, 7))
        for flag in ('--tick', '--max-tick', '--max-step-index'):
            self.assertEqual(total.parse_args(['--run-id', 'r', flag, '3715'])[0].max_tick, 3715)

    def test_robot_subset_and_original_query_options_are_preserved(self):
        args, options, ids = total.parse_args([
            '--run-id', 'r', '--robot-ids', '2,17', '--task-ids', 'task-A,task-B',
            '--history-ticks', '10', '--queries', 'w0-w6', '--param', 'max_state_age_ticks=9',
            '--max-tasks', '4', '--repeat', '20', '--seed', '42',
        ])
        jobs = list(common.iter_random_jobs(options, ids, args))
        self.assertEqual({opt.robot_id for opt, _, _ in jobs}, {2, 17})
        self.assertTrue(all(opt.task_ids == ('task-A', 'task-B') and opt.history_ticks == 10
                            and opt.params == {'max_state_age_ticks': 9} and opt.selection == 'w0-w6'
                            for opt, _, _ in jobs))
        self.assertIsNone(options.tick)

    def test_invalid_bounds_and_scope_overrides_fail_before_graph_access(self):
        for flags in (['--max-agent-id', '0'], ['--tick', '0'], ['--param', 't=999'],
                      ['--max-agent-id', '2', '--robot-ids', '17']):
            with self.subTest(flags=flags), patch('sys.stderr', io.StringIO()), self.assertRaises(SystemExit):
                total.parse_args(['--run-id', 'r', *flags])

    def test_dry_runs_report_different_repeat_semantics_without_connecting(self):
        for entry, expected in ((per_robot, 2000), (total, 20)):
            with self.subTest(entry=entry.__name__), \
                    patch.object(common.base, '_make_driver', side_effect=AssertionError('no catalog read')), \
                    patch.object(common.base, 'load_ray', side_effect=AssertionError('no runtime')), \
                    patch('neo4j.GraphDatabase.driver', side_effect=AssertionError('no connection')), \
                    patch('sys.stdout', io.StringIO()) as output:
                code = entry.main(['--run-id', 'r', '--queries', 'all', '--repeat', '20', '--dry-run', '--seed', '42'])
                payload = json.loads(output.getvalue())
                self.assertEqual(code, 0)
                self.assertEqual(payload['planned_contexts'], expected)
                self.assertEqual(len(payload['queries']), 28)
                self.assertFalse(payload['state_catalog_preloaded'])
                self.assertEqual(len(payload['sample_preview']), 10)


class RandomRaySchedulerTests(unittest.TestCase):
    def run_fake(self, entry, folder, ray, *, repeat=5):
        args, options, ids = entry.parse_args([
            '--run-id', 'r', '--robot-ids', '1-2', '--repeat', str(repeat), '--max-workers', '2',
            '--tick', '20', '--seed', '42', '--password', 'TEST_PRIVATE_VALUE',
            '--progress-every', '0', '--output-dir', str(Path(folder) / 'output'),
        ])
        with patch.object(common.base, 'choose_cpu_ids', return_value=[0, 1]), \
                patch.object(common.base, '_make_driver', side_effect=AssertionError('no startup catalog read')), \
                patch('sys.stdout', io.StringIO()):
            return common.run_benchmark(options, ids, args, ray_module=ray), args, options, ids

    def test_both_modes_schedule_correct_counts_and_record_actual_targets(self):
        for entry, expected in ((per_robot, 10), (total, 5)):
            with self.subTest(entry=entry.__name__), tempfile.TemporaryDirectory() as folder:
                ray = FakeRay()
                summary, args, options, ids = self.run_fake(entry, folder, ray)
                self.assertEqual(summary['status'], 'ok')
                self.assertEqual(summary['planned_contexts'], expected)
                self.assertEqual(summary['context_count'], expected)
                self.assertEqual(summary['success_count'], expected)
                self.assertEqual(len(ray.submissions), expected)
                self.assertFalse(summary['state_catalog_preloaded'])
                targets = {index: (opt.robot_id, opt.tick) for opt, index, _ in common.iter_random_jobs(options, ids, args)}
                output = Path(folder) / 'output'
                self.assertEqual({path.name for path in output.iterdir()}, {'queries.jsonl', 'summary.json'})
                content = (output / 'queries.jsonl').read_text()
                self.assertNotIn('TEST_PRIVATE_VALUE', content)
                rows = [json.loads(line) for line in content.splitlines()]
                self.assertEqual(len(rows), expected)
                for row in rows:
                    self.assertEqual((row['requested_robot_id'], row['requested_tick']), targets[row['context_index']])
                    self.assertEqual(row['round_number'], row['context_index'] + 1)
                self.assertEqual(json.loads((output / 'summary.json').read_text()), summary)
                with patch.object(common, 'run_benchmark', return_value=summary), \
                        patch('sys.stdout', io.StringIO()) as stream:
                    self.assertEqual(entry.main(['--run-id', 'r']), 0)
                self.assertIn(str(output / 'queries.jsonl'), stream.getvalue())
                self.assertIn(str(output / 'summary.json'), stream.getvalue())
                self.assertNotIn('contexts.jsonl', stream.getvalue())
                self.assertEqual(ray.shutdown_calls, 1)
                self.assertTrue(all(actor.closed for actor in ray.actors))

    def test_failed_actor_does_not_drop_remaining_random_jobs(self):
        with tempfile.TemporaryDirectory() as folder:
            summary, _, _, _ = self.run_fake(total, folder, FakeRay(fail_jobs={1}), repeat=20)
            self.assertEqual(summary['status'], 'error')
            self.assertEqual(summary['context_count'], 20)
            self.assertEqual(summary['measured_contexts'], 19)

    def test_startup_failure_still_writes_summary_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as folder:
            ray = FakeRay(fail_ready=True)
            summary, _, _, _ = self.run_fake(total, folder, ray)
            self.assertEqual(summary['status'], 'error')
            self.assertEqual(summary['context_count'], 0)
            self.assertEqual(summary['query_phase_wall_ms'], 0.0)
            self.assertTrue((Path(folder) / 'output/summary.json').is_file())
            self.assertEqual(ray.shutdown_calls, 1)

    def test_existing_output_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / 'output'
            output.mkdir()
            marker = output / 'keep.txt'
            marker.write_text('original')
            ray = FakeRay()
            with self.assertRaises(FileExistsError):
                self.run_fake(total, folder, ray)
            self.assertEqual(marker.read_text(), 'original')
            self.assertEqual(ray.actors, [])

    def test_original_worker_w0_and_history_use_the_random_tick(self):
        args, options, ids = total.parse_args([
            '--run-id', 'r', '--queries', 'core', '--history-ticks', '10', '--repeat', '3',
            '--max-agent-id', '3', '--tick', '100', '--seed', '42',
        ])
        connection = common.base.ProcessConnection('bolt://stub', 'neo4j', 'TEST_PRIVATE_VALUE')
        driver = make_stub_driver(connection)
        with patch.object(common.base, 'pin_actor_threads', return_value=1), \
                patch.object(common.base.os, 'sched_getaffinity', return_value={0}):
            actor = common.base.RayContextWorker(0, 0, connection, Mock(return_value=driver))
            for opt, index, repeat in common.iter_random_jobs(options, ids, args):
                context, records = actor.execute(opt, index, repeat, time.perf_counter())
                self.assertEqual(context['tick'], opt.tick)
                self.assertEqual(context['robot_id'], opt.robot_id)
                self.assertEqual(records[0]['parameters']['at_tick'], opt.tick)
                self.assertTrue(all(record['parameters'].get('t', opt.tick) == opt.tick for record in records))
                for record in records:
                    if 'from_tick' in record['parameters']:
                        self.assertEqual(record['parameters']['from_tick'], max(0, opt.tick - 10))
                    self.assertEqual(record['transaction_mode'], 'auto_commit_per_query')
            actor.close()


if __name__ == '__main__':
    unittest.main()
