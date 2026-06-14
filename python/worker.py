"""
worker.py

这个文件是本次新增的 TaskTracker / Worker。

它负责：
1. 作为常驻进程运行；
2. 不断向 master 轮询任务；
3. 收到 map 任务后执行 mapper，并完成 shuffle 分区写文件；
4. 收到 reduce 任务后聚合中间数据，执行 reducer；
5. 把任务完成或失败情况汇报给 master；
6. 可选启动 /health HTTP 服务，证明 worker 也是服务形式运行。

当前基础版的 worker 是“主动拉取任务”的模型：
worker -> GET /task -> master 返回任务 -> worker 执行 -> POST /task_done

这样实现最简单，也便于课堂演示。
"""

import argparse
import gzip
import hashlib
import json
import os
import pickle
import sys
import threading
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Tuple
from urllib.error import URLError

from mapper import Mapper
from mr_common import ensure_dir, http_json, make_url, write_json
from reducer import Reducer


class WorkerRuntime:
    def __init__(self, worker_id: str):
        self.worker_id = worker_id
        self.start_time = time.time()
        self.current_task = None
        self.completed_tasks = 0
        self.failed_tasks = 0
        self.connection_errors = 0


class HealthHandler(BaseHTTPRequestHandler):
    """worker 健康检查 HTTP 接口。

    访问：
    http://127.0.0.1:9001/health

    可以看到 worker 当前是否运行、执行了多少任务等。
    """

    runtime: WorkerRuntime

    def log_message(self, fmt: str, *args) -> None:
        # 不输出默认 HTTP 日志，避免控制台太乱。
        return

    def do_GET(self) -> None:
        if self.path == '/health':
            write_json(self, 200, {
                'ok': True,
                'worker_id': self.runtime.worker_id,
                'uptime': time.time() - self.runtime.start_time,
                'current_task': self.runtime.current_task,
                'completed_tasks': self.runtime.completed_tasks,
                'failed_tasks': self.runtime.failed_tasks,
                'connection_errors': self.runtime.connection_errors,
            })
        else:
            write_json(self, 404, {'error': 'not found'})


def load_mapper(path: str) -> Mapper:
    with open(path, 'rb') as f:
        mapper_cls = pickle.load(f)
    return mapper_cls()


def load_reducer(path: str) -> Reducer:
    with open(path, 'rb') as f:
        reducer_cls = pickle.load(f)
    return reducer_cls()


def load_combiner(path: str) -> Reducer:
    with open(path, 'rb') as f:
        combiner_cls = pickle.load(f)
    return combiner_cls()


def partition_key(key: Any, num_reducers: int) -> int:
    """根据 key 计算它应该进入哪个 reducer 分区。

    为什么不用 Python 内置 hash？
    - Python 内置 hash 在不同进程启动时可能不同；
    - 分布式系统需要稳定分区；
    - 所以这里用 md5(str(key))，保证同一个 key 总是进入同一个 reducer。
    """
    digest = hashlib.md5(str(key).encode('utf-8')).hexdigest()
    return int(digest, 16) % num_reducers


def run_map_task(task: Dict[str, Any]) -> Dict[str, Any]:
    mapper = load_mapper(task['mapper_path'])
    num_reducers = int(task['num_reducers'])
    ensure_dir(task['intermediate_dir'])

    partitions: List[List[Tuple[Any, Any]]] = [[] for _ in range(num_reducers)]
    combine_before_records = 0

    with open(task['input_file'], 'r', encoding='utf-8') as f:
        for line in f:
            for key, value in mapper.map(line.rstrip('\n')):
                reducer_id = partition_key(key, num_reducers)
                partitions[reducer_id].append((key, value))
                combine_before_records += 1

    enable_combine = bool(task.get('enable_combine', False))
    if enable_combine and task.get('combiner_path'):
        combiner = load_combiner(task['combiner_path'])
        combined_partitions: List[List[Tuple[Any, Any]]] = [[] for _ in range(num_reducers)]
        for reducer_id, pairs in enumerate(partitions):
            grouped: Dict[str, List[Any]] = {}
            original_keys: Dict[str, Any] = {}
            for key, value in pairs:
                key_id = json.dumps(key, sort_keys=True, ensure_ascii=False)
                if key_id not in grouped:
                    grouped[key_id] = []
                    original_keys[key_id] = key
                grouped[key_id].append(value)
            for key_id, values in grouped.items():
                combined_key, combined_value = combiner.reduce(original_keys[key_id], values)
                combined_partitions[reducer_id].append((combined_key, combined_value))
        partitions = combined_partitions

    output_files: Dict[str, str] = {}
    map_index = task['task_id'].split('-')[-1]
    compress_shuffle = bool(task.get('compress_shuffle', False))
    intermediate_records = 0
    intermediate_bytes = 0

    for reducer_id, pairs in enumerate(partitions):
        ext = '.jsonl.gz' if compress_shuffle else '.jsonl'
        path = os.path.join(
            task['intermediate_dir'],
            f'map-{map_index}-reduce-{reducer_id}{ext}',
        )

        pairs.sort(key=lambda kv: str(kv[0]))

        open_func = gzip.open if compress_shuffle else open
        with open_func(path, 'wt', encoding='utf-8') as f:
            for key, value in pairs:
                f.write(json.dumps([key, value], ensure_ascii=False) + '\n')
                intermediate_records += 1

        intermediate_bytes += os.path.getsize(path)
        output_files[str(reducer_id)] = path

    return {
        'output_files': output_files,
        'intermediate_records': intermediate_records,
        'intermediate_bytes': intermediate_bytes,
        'combine_before_records': combine_before_records,
        'combine_after_records': intermediate_records,
    }


def run_reduce_task(task: Dict[str, Any]) -> str:
    """执行一个 reduce task。

    输入：
    - task['input_files'] 是属于该 reducer 分区的所有中间文件；
    - task['reducer_path'] 是 reducer.pkl。

    主要流程：
    1. 读取所有中间文件；
    2. 把相同 key 的 value 放到同一个列表里；
    3. 对每个 key 调用 reducer.reduce(key, values)；
    4. 写出 part-xxxxx.txt。
    """
    reducer = load_reducer(task['reducer_path'])

    # grouped 用 key_id 做字典键。
    # key_id 是 key 的 JSON 字符串形式，这样可以支持更广泛的 key 类型。
    grouped: Dict[str, List[Any]] = defaultdict(list)
    original_keys: Dict[str, Any] = {}

    for input_file in task['input_files']:
        if not os.path.exists(input_file):
            continue

        open_func = gzip.open if input_file.endswith('.gz') else open
        with open_func(input_file, 'rt', encoding='utf-8') as f:
            for line in f:
                if not line.strip():
                    continue

                key, value = json.loads(line)
                key_id = json.dumps(key, sort_keys=True, ensure_ascii=False)
                original_keys[key_id] = key
                grouped[key_id].append(value)

    ensure_dir(task['reduce_dir'])
    output_file = os.path.join(
        task['reduce_dir'],
        f'part-{int(task["reducer_id"]):05d}.txt',
    )

    with open(output_file, 'w', encoding='utf-8') as out:
        # 排序是为了输出稳定，方便演示。
        for key_id in sorted(grouped.keys(), key=str):
            key = original_keys[key_id]
            result_key, result_value = reducer.reduce(key, grouped[key_id])
            out.write(f'{result_key}\t{result_value}\n')

    return output_file


def execute_task(task: Dict[str, Any]) -> Dict[str, Any]:
    if task['type'] == 'map':
        return run_map_task(task)

    if task['type'] == 'reduce':
        return {'output_file': run_reduce_task(task)}

    raise ValueError(f'unknown task type: {task["type"]}')


def start_health_server(
    runtime: WorkerRuntime,
    host: str,
    port: int,
) -> ThreadingHTTPServer | None:
    """启动 worker 的健康检查服务。

    如果 port <= 0，则不启动。
    """
    if port <= 0:
        return None

    HealthHandler.runtime = runtime
    server = ThreadingHTTPServer((host, port), HealthHandler)

    # daemon=True 表示主线程退出时，health 线程也跟着退出。
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    print(f'[worker:{runtime.worker_id}] health service on http://{host}:{port}/health')
    return server


def main() -> None:
    parser = argparse.ArgumentParser(description='Distributed MapReduce worker / TaskTracker')
    parser.add_argument('--master', default='http://127.0.0.1:8000')
    parser.add_argument('--worker-id', default=None)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=0, help='optional worker health service port; 0 disables it')
    parser.add_argument('--poll-interval', type=float, default=0.5)
    args = parser.parse_args()

    worker_id = args.worker_id or f'worker-{os.getpid()}'
    runtime = WorkerRuntime(worker_id)

    # 可选启动 worker 自己的 HTTP health 服务。
    health_server = start_health_server(runtime, args.host, args.port)

    print(f'[worker:{worker_id}] polling master {args.master}')

    backoff = args.poll_interval
    max_backoff = 30.0
    max_connection_errors = 20

    try:
        while True:
            try:
                resp = http_json(
                    'GET',
                    make_url(args.master, '/task', {'worker_id': worker_id}),
                    timeout=5,
                )

                backoff = args.poll_interval
                runtime.connection_errors = 0

                if not resp.get('has_task'):
                    time.sleep(args.poll_interval)
                    continue

                task = resp['task']
                runtime.current_task = f"{task['job_id']}:{task['task_id']}"
                print(f'[worker:{worker_id}] start {runtime.current_task}')

                result = execute_task(task)

                done_payload = {
                    'worker_id': worker_id,
                    'job_id': task['job_id'],
                    'task_id': task['task_id'],
                    **result,
                }
                http_json('POST', make_url(args.master, '/task_done'), done_payload, timeout=10)

                runtime.completed_tasks += 1
                print(f'[worker:{worker_id}] done {runtime.current_task}')
                runtime.current_task = None

            except KeyboardInterrupt:
                break

            except URLError as exc:
                runtime.connection_errors += 1
                runtime.current_task = None

                if runtime.connection_errors >= max_connection_errors:
                    print(f'[worker:{worker_id}] master unreachable after {max_connection_errors} attempts, exiting')
                    break

                print(f'[worker:{worker_id}] connection error ({runtime.connection_errors}/{max_connection_errors}): {exc}')
                time.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

            except Exception as exc:
                runtime.failed_tasks += 1
                print(f'[worker:{worker_id}] error: {exc}')

                if runtime.current_task:
                    try:
                        job_id, task_id = runtime.current_task.split(':', 1)
                        http_json('POST', make_url(args.master, '/task_failed'), {
                            'worker_id': worker_id,
                            'job_id': job_id,
                            'task_id': task_id,
                            'error': str(exc),
                        }, timeout=5)
                    except Exception as report_exc:
                        print(f'[worker:{worker_id}] failed to report error: {report_exc}')

                    runtime.current_task = None

                time.sleep(args.poll_interval)

    finally:
        if health_server is not None:
            health_server.shutdown()
            health_server.server_close()

        print(f'[worker:{worker_id}] stopped')


if __name__ == '__main__':
    main()
