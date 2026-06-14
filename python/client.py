"""
client.py

这个文件是本次新增的“命令行客户端”。

它不是 master，也不是 worker，而是用户提交作业的入口。

它提供三个命令：
1. submit   提交一个 MapReduce 作业
2. status   查询某个作业状态
3. shutdown 关闭 master，主要给 run_distributed.sh 自动清理使用

后续继续修改时：
- 要增加新的命令行参数，例如 --enable-combine，可以从 submit 子命令这里加。
- 要显示更详细的进度，也可以在 submit(args) 的 while 循环里改。
"""

import argparse
import sys
import time

from mr_common import http_json, make_url


def submit(args) -> int:
    """提交 MapReduce 作业到 master。

    这里把命令行参数整理成 payload，发给 master 的 POST /jobs 接口。
    """
    payload = {
        'input_path': args.input,
        'output_path': args.output,
        'mapper_path': args.mapper,
        'reducer_path': args.reducer,
        'num_mappers': args.num_mappers,
        'num_reducers': args.num_reducers,
        'enable_combine': args.enable_combine,
        'combiner_path': args.combiner or '',
        'split_mode': args.split_mode,
        'split_size': args.split_size,
        'compress_shuffle': args.compress_shuffle,
    }

    # POST /jobs：master 收到后会创建 job、切分输入、生成 map 任务。
    job = http_json('POST', make_url(args.master, '/jobs'), payload)
    job_id = job['job_id']
    print(f'[client] submitted {job_id}')

    # 如果没有 --wait，提交后直接返回。
    if not args.wait:
        print(job)
        return 0

    # 如果带了 --wait，就轮询 master 查询 job 状态，直到 done 或 failed。
    while True:
        status = http_json('GET', make_url(args.master, f'/jobs/{job_id}'))
        print(
            f"[client] {job_id} status={status['status']} phase={status['phase']} "
            f"map={status['map_tasks']} reduce={status['reduce_tasks']}"
        )

        if status['status'] == 'done':
            print(f"[client] output: {status['output_path']}")
            return 0

        if status['status'] == 'failed':
            print(f"[client] failed: {status.get('error')}", file=sys.stderr)
            return 1

        time.sleep(args.interval)


def status(args) -> int:
    """查询某个 job 的状态。

    用法：
    python client.py --master http://127.0.0.1:8000 status job-xxxx
    """
    print(http_json('GET', make_url(args.master, f'/jobs/{args.job_id}')))
    return 0


def shutdown(args) -> int:
    """关闭 master 服务。

    主要用于 run_distributed.sh 退出时自动清理。
    """
    print(http_json('POST', make_url(args.master, '/shutdown'), {}))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description='Distributed MapReduce client')
    parser.add_argument('--master', default='http://127.0.0.1:8000')

    # subparsers 表示支持多个子命令：submit/status/shutdown。
    sub = parser.add_subparsers(dest='cmd', required=True)

    # submit 子命令：提交作业。
    p_submit = sub.add_parser('submit')
    p_submit.add_argument('--input', required=True)
    p_submit.add_argument('--output', required=True)
    p_submit.add_argument('--mapper', required=True)
    p_submit.add_argument('--reducer', required=True)
    p_submit.add_argument('--num-mappers', type=int, default=2)
    p_submit.add_argument('--num-reducers', type=int, default=2)
    p_submit.add_argument('--enable-combine', action='store_true')
    p_submit.add_argument('--combiner')
    p_submit.add_argument('--split-mode', choices=['lines', 'bytes'], default='lines')
    p_submit.add_argument('--split-size', type=int, default=0)
    p_submit.add_argument('--compress-shuffle', action='store_true')
    p_submit.add_argument('--wait', action='store_true')
    p_submit.add_argument('--interval', type=float, default=0.5)
    p_submit.set_defaults(func=submit)

    # status 子命令：查询作业。
    p_status = sub.add_parser('status')
    p_status.add_argument('job_id')
    p_status.set_defaults(func=status)

    # shutdown 子命令：关闭 master。
    p_shutdown = sub.add_parser('shutdown')
    p_shutdown.set_defaults(func=shutdown)

    args = parser.parse_args()
    raise SystemExit(args.func(args))


if __name__ == '__main__':
    main()
