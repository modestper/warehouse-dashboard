"""每个指定 robot 执行 repeat 包查询；每包本地随机生成 tick。"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.random import _random_ray as common


# 每包 tick 在1至此上限之间随机生成；按运行实际保存的 tick 范围设置。
MAX_TICK = 10000


def parse_args(argv=None):
    return common.parse_args(argv, total_repeat=False, max_tick=MAX_TICK)


run_benchmark = common.run_benchmark
iter_random_jobs = common.iter_random_jobs
dry_run = common.dry_run


def main(argv=None):
    return common.main(argv, parser=parse_args)


if __name__ == '__main__':
    raise SystemExit(main())
