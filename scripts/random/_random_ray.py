"""Shared Ray executor for locally randomized warehouse query targets."""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import datetime
import os
from pathlib import Path
import random
import sys
import tempfile
import time

from backend.robot_operation_context import (
    CATALOG_VERSION, DEFAULT_PARAMS, ContextOptions, select_queries, validate_options,
)
from ops.warehouse_kg_config import Neo4jConnection
from scripts import warehouse_llm_context_queries_ray as base
from scripts.warehouse_llm_context_queries import (
    json_text, nonnegative, parse_param, percentile, positive, positive_float, print_queries, robot_ids, summary_from,
)


def parse_args(argv=None, *, total_repeat=False, max_agent_id=100, max_tick=10000):
    connection = Neo4jConnection.from_env()
    parser = argparse.ArgumentParser(
        description=('本地随机 robot ID 和 tick；repeat 为总查询包数。' if total_repeat else
                     '保留每个 robot 的重复次数，每包在本地随机生成 tick。'))
    parser.add_argument('--uri', default=connection.uri)
    parser.add_argument('--user', default=connection.user)
    parser.add_argument('--password', default=connection.password or base.DEFAULT_PASSWORD)
    parser.add_argument('--database', default=connection.database)
    parser.add_argument('--run-id', default=os.environ.get('KG_RUN_ID'))
    parser.add_argument('--queries', default='core')
    parser.add_argument('--list-queries', action='store_true')
    parser.add_argument('--robot-id', action='append', type=nonnegative, default=[])
    parser.add_argument('--robot-ids', help='逗号或范围；可限制机器人候选集合')
    parser.add_argument('--max-tick', '--tick', '--max-step-index', dest='max_tick', type=positive,
                        default=max_tick, help='随机 tick 上限（含），范围为1至上限；--tick 在本入口也是上限')
    if total_repeat:
        parser.add_argument('--max-agent-id', '--max-robot-id', dest='max_agent_id', type=positive,
                            default=max_agent_id, help='默认随机生成1至该上限的整数 robot ID')
    parser.add_argument('--seed', type=int)
    parser.add_argument('--task-id', action='append', default=[])
    parser.add_argument('--task-ids')
    parser.add_argument('--max-tasks', type=positive, default=8)
    parser.add_argument('--history-ticks', type=positive, default=60)
    parser.add_argument('--param', action='append', type=parse_param, default=[])
    parser.add_argument('--repeat', type=positive, default=1,
                        help='总查询包数' if total_repeat else '每个 robot 的查询包数')
    parser.add_argument('--max-workers', type=positive, default=base.DEFAULT_WORKERS)
    parser.add_argument('--cpu-ids')
    parser.add_argument('--startup-timeout', type=positive_float, default=180.0)
    parser.add_argument('--max-connection-pool-size', type=positive, default=1)
    parser.add_argument('--transaction-timeout', type=positive_float, default=30.0)
    parser.add_argument('--output-dir', type=Path, help='全新输出目录；不覆盖已有结果')
    parser.add_argument('--include-cypher', action='store_true')
    parser.add_argument('--print-context', action='store_true')
    parser.add_argument('--progress-every', type=nonnegative, default=20)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--explain', action='store_true')
    args = parser.parse_args(argv)
    args.total_repeat = total_repeat
    if not total_repeat:
        args.max_agent_id = None
    if args.list_queries:
        return args, None, None
    try:
        if args.max_tick < 1 or total_repeat and args.max_agent_id < 1:
            raise ValueError('随机编号上限必须是正整数')
        if len(dict(args.param)) != len(args.param):
            raise ValueError('--param 包含重复参数')
        tasks = args.task_id + [item.strip() for item in (args.task_ids or '').split(',') if item.strip()]
        options = ContextOptions(run_id=args.run_id, selection=args.queries, tick=None,
            task_ids=tuple(dict.fromkeys(tasks)), max_tasks=args.max_tasks, history_ticks=args.history_ticks,
            params=dict(args.param), include_cypher=args.include_cypher, explain=args.explain)
        validate_options(options)
        ids = (robot_ids(args.robot_ids, args.robot_id) if args.robot_ids or args.robot_id else
               None if total_repeat else list(range(1, args.max_workers + 1)))
        if total_repeat and ids and any(not 1 <= rid <= args.max_agent_id for rid in ids):
            raise ValueError(f'限定 robot ID 必须位于1至{args.max_agent_id}')
    except (ValueError, argparse.ArgumentTypeError) as exc:
        parser.error(str(exc))
    return args, options, ids


def sampling_mode(args):
    return 'random_robot_tick' if args.total_repeat else 'random_tick_per_robot'


def planned_contexts(ids, args):
    return args.repeat if args.total_repeat else len(ids) * args.repeat


def iter_random_jobs(options, ids, args):
    """No graph access: sample targets once per pack, with replacement."""
    rng = random.Random(args.seed)
    if args.total_repeat:
        for index in range(args.repeat):
            rid = rng.choice(ids) if ids else rng.randint(1, args.max_agent_id)
            yield replace(options, robot_id=rid, tick=rng.randint(1, args.max_tick)), index, index
    else:
        for repeat_index in range(args.repeat):
            for offset, rid in enumerate(ids):
                yield (replace(options, robot_id=rid, tick=rng.randint(1, args.max_tick)),
                       repeat_index * len(ids) + offset, repeat_index)


def dry_run(options, ids, args):
    queries, automatic = select_queries(options.selection, explicit_tasks=bool(options.task_ids))
    from itertools import islice
    preview = [dict(context_index=index, repeat_index=repeat, robot_id=opt.robot_id, tick=opt.tick)
               for opt, index, repeat in islice(iter_random_jobs(options, ids, args), 10)]
    print(json_text(dict(catalog_version=CATALOG_VERSION, mode='dry_run', execution_backend='ray',
        transaction_mode='auto_commit_per_query', run_id=options.run_id,
        sampling_mode=sampling_mode(args), state_catalog_preloaded=False,
        repeat_semantics='total_contexts' if args.total_repeat else 'per_robot',
        robot_ids=ids, max_agent_id=args.max_agent_id, max_tick=args.max_tick,
        repeat=args.repeat, planned_contexts=planned_contexts(ids, args),
        planned_query_slots=planned_contexts(ids, args) * len(queries), seed=args.seed,
        max_workers=args.max_workers, sample_preview=preview,
        effective_defaults={**DEFAULT_PARAMS, **options.params},
        note='每包沿用原w0锚定tick；w0及业务查询均计时，不提前加载状态或Step目录。',
        queries=[dict(id=q.id, name=q.name, automatic=q.id in automatic, requires_tasks=q.requires_tasks,
                      required_params=q.required_params, cypher=q.cypher) for q in queries]), pretty=True))


def run_benchmark(options, ids, args, *, driver_factory=None, ray_module=None):
    validate_options(options)
    ray = ray_module or base.load_ray()
    if ray.is_initialized():
        raise RuntimeError('当前 Python 已连接 Ray；请用独立进程运行此入口，不复用仿真集群')
    cpu_ids = base.choose_cpu_ids(args.max_workers, args.cpu_ids)
    connection = base.ProcessConnection(args.uri, args.user, args.password, args.database,
                                       args.transaction_timeout, args.max_connection_pool_size)
    output = args.output_dir or Path('data/warehouse_context_queries_random') / sampling_mode(args) / (
        datetime.now().strftime('%Y%m%d-%H%M%S-%f'))
    output.mkdir(parents=True, exist_ok=False)
    ray_temp_dir = tempfile.mkdtemp(prefix='whq-random-', dir='/tmp')
    actors, worker_info, context_stats, records = [], [], [], []
    cleanup_errors, run_error = [], None
    jobs = iter_random_jobs(options, ids, args)
    total = planned_contexts(ids, args)
    wall_started = time.perf_counter()
    query_started = query_ended = None
    with (output / 'queries.jsonl').open('w', encoding='utf-8') as query_file:

        def save_result(context, query_records, job):
            target, index, _ = job
            metadata = dict(sampling_mode=sampling_mode(args), requested_tick=target.tick,
                            requested_robot_id=target.robot_id, round_number=index + 1)
            for row in query_records:
                row.update(metadata)
                query_file.write(json_text(row) + '\n')
            query_file.flush()
            context_stats.append({key: context.get(key) for key in ('status', 'elapsed_ms', 'worker_pid', 'elapsed_measured')})
            records.extend(query_records)
            if args.print_context:
                print(json_text({**context, **metadata}, pretty=True))
            if args.progress_every and len(context_stats) % args.progress_every == 0:
                print(f'进度: {len(context_stats)}/{total} contexts', flush=True)

        def save_failure(job, exc, info=None):
            job_options, index, repeat_index = job
            context = base._error_context(job_options, index, exc)
            context.update(execution_backend='ray', concurrency_mode='ray', repeat_index=repeat_index,
                elapsed_measured=False, worker_pid=None, assigned_worker_pid=(info or {}).get('worker_pid'),
                worker_index=(info or {}).get('worker_index'), cpu_id=(info or {}).get('cpu_id'))
            save_result(context, [], job)

        pending = {}

        def submit(actor, info, job):
            try:
                ref = actor.execute.remote(*job, time.perf_counter())
                pending[ref] = actor, info, job
            except Exception as exc:
                save_failure(job, exc, info)

        try:
            print(f'本地参数生成完成，计划 {total} 包；正在启动 {args.max_workers} 个 Ray Actor……', flush=True)
            pythonpath = os.pathsep.join(filter(None, (str(base.ROOT), os.environ.get('PYTHONPATH'))))
            ray.init(address='local', num_cpus=args.max_workers, include_dashboard=False,
                object_store_memory=128*1024*1024, _temp_dir=ray_temp_dir,
                _node_ip_address='127.0.0.1', log_to_driver=False,
                runtime_env={'env_vars': {'PYTHONPATH': pythonpath, 'PYTHONDONTWRITEBYTECODE': '1',
                    'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'}})
            actor_class = ray.remote(num_cpus=1, max_concurrency=1, max_restarts=0, max_task_retries=0)(base.RayContextWorker)
            for index, cpu in enumerate(cpu_ids):
                actors.append(actor_class.remote(index, cpu, connection, driver_factory))
            worker_info = ray.get([actor.ready.remote() for actor in actors], timeout=args.startup_timeout)
            if len({info['worker_pid'] for info in worker_info}) != args.max_workers:
                raise RuntimeError('Ray 未创建预期数量的独立 Actor 进程')
            for cpu, info in zip(cpu_ids, worker_info):
                if info['affinity_cpus'] != [cpu]:
                    raise RuntimeError('Actor CPU 绑定校验失败')
            print('Actor 已就绪，开始查询。', flush=True)
            query_started = time.perf_counter()
            for actor, info in zip(actors, worker_info):
                job = next(jobs, None)
                if job is not None:
                    submit(actor, info, job)
            while pending:
                ready, _ = ray.wait(list(pending), num_returns=1)
                ref = ready[0]
                actor, info, job = pending.pop(ref)
                try:
                    context, query_records = ray.get(ref)
                except Exception as exc:
                    save_failure(job, exc, info)
                else:
                    save_result(context, query_records, job)
                    following = next(jobs, None)
                    if following is not None:
                        submit(actor, info, following)
            for job in jobs:
                run_error = dict(error_type='NoAvailableActors', error='所有查询Actor已失效，未分配任务标记失败')
                save_failure(job, RuntimeError(run_error['error']))
            query_ended = time.perf_counter()
        except Exception as exc:
            run_error = dict(error_type=type(exc).__name__, error=str(exc))
        finally:
            cleanup_started = time.perf_counter()
            if query_started is not None and query_ended is None:
                query_ended = cleanup_started
            close_refs = []
            for actor in actors:
                try:
                    close_refs.append(actor.close.remote())
                except Exception as exc:
                    cleanup_errors.append(type(exc).__name__)
            if close_refs:
                try:
                    ray.get(close_refs, timeout=10)
                except Exception as exc:
                    cleanup_errors.append(type(exc).__name__)
            for actor in actors:
                try:
                    ray.kill(actor, no_restart=True)
                except Exception as exc:
                    cleanup_errors.append(type(exc).__name__)
            try:
                ray.shutdown()
            except Exception as exc:
                cleanup_errors.append(type(exc).__name__)
    ended = time.perf_counter()
    summary = summary_from(records, context_stats, (ended - wall_started) * 1000)
    measured = [row['elapsed_ms'] for row in context_stats if row['elapsed_measured']]
    pids = sorted({row['worker_pid'] for row in context_stats if row['worker_pid'] is not None})
    summary.update(execution_backend='ray', concurrency_mode='ray', transaction_mode='auto_commit_per_query',
        status='error' if run_error or cleanup_errors or any(c['status'] in {'error', 'unavailable'} for c in context_stats) else 'ok',
        run_error=run_error, cleanup_errors=cleanup_errors, run_id=options.run_id, database=args.database,
        requested_tick=None, robot_ids=ids, repeat=args.repeat, planned_contexts=total,
        sampling_mode=sampling_mode(args), state_catalog_preloaded=False,
        repeat_semantics='total_contexts' if args.total_repeat else 'per_robot',
        random_seed=args.seed, random_tick_min=1, random_tick_max=args.max_tick,
        max_agent_id=args.max_agent_id,
        max_workers=args.max_workers, ray_cpus_per_actor=1, created_actor_handles=len(actors),
        started_worker_count=len(worker_info), worker_info=worker_info,
        observed_worker_count=len(pids), worker_pids=pids, cpu_ids=cpu_ids,
        cpu_binding='distinct_physical_cores', system_cpu_exclusivity=False,
        connection_pool_size_per_process=args.max_connection_pool_size,
        measured_contexts=len(measured), context_p50_ms=percentile(measured, .50),
        context_p95_ms=percentile(measured, .95),
        ray_startup_ms=((query_started or cleanup_started)-wall_started)*1000,
        query_phase_wall_ms=(query_ended-query_started)*1000 if query_started is not None else 0.0,
        ray_cleanup_ms=(ended-cleanup_started)*1000, ray_temp_dir=ray_temp_dir,
        mode='explain' if options.explain else 'read', output_dir=str(output.resolve()))
    summary.update(base.final_output_metrics(records, context_stats, summary['wall_ms']))
    (output / 'summary.json').write_text(json_text(summary, pretty=True) + '\n', encoding='utf-8')
    return summary


def main(argv=None, *, parser):
    args, options, ids = parser(argv)
    if args.list_queries:
        print_queries()
        return 0
    if args.dry_run:
        dry_run(options, ids, args)
        return 0
    try:
        summary = run_benchmark(options, ids, args)
    except Exception as exc:
        print(json_text(dict(status='error', error_type=type(exc).__name__, error=str(exc))), file=sys.stderr)
        return 1
    base.print_summary(summary, include_context_log=False)
    return 1 if summary['status'] == 'error' else 0
