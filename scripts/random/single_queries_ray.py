"""repeat 为总查询包数，每包在本地随机生成 robot ID 和 tick。"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.random import _random_ray as common


# 两个上限均包含端点；robot ID 与 tick 在1至上限之间随机生成。
MAX_AGENT_ID = 100
MAX_TICK = 10000


def parse_args(argv=None):
    return common.parse_args(argv, total_repeat=True, max_agent_id=MAX_AGENT_ID, max_tick=MAX_TICK)


run_benchmark = common.run_benchmark
iter_random_jobs = common.iter_random_jobs
dry_run = common.dry_run


def main(argv=None):
    return common.main(argv, parser=parse_args)


if __name__ == '__main__':
    raise SystemExit(main())
