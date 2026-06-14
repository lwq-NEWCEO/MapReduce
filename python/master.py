"""
master.py

这个文件是本次新增的 JobTracker / Master。

它负责：
1. 作为 HTTP 服务运行；
2. 接收 client 提交的作业；
3. 把输入文件切分成多个 split；
4. 创建 map 任务；
5. 分配任务给 worker；
6. 所有 map 完成后创建 reduce 任务；
7. 所有 reduce 完成后合并最终输出。

对应项目基本要求：
a. master 以服务形式运行；
b. 可以执行 map、shuffle、reduce 三阶段；
c. 通过 mapper.pkl / reducer.pkl 间接支持可编程 map/reduce 接口。

注意：
当前基础版默认 master 和 worker 共享同一套文件路径。
也就是说适合本机多进程演示；如果要真正跨机器，需要把输入 split 和中间文件改成网络传输或共享存储。
"""

import argparse
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List
from urllib.parse import parse_qs, urlparse

from mr_common import abs_path, ensure_dir, read_json_body, write_json


class MasterState:
    """保存 master 内部状态。

    jobs 是核心数据结构：
    {
      job_id: {
        status,
        phase,
        map_tasks,
        reduce_tasks,
        ...
      }
    }

    因为 ThreadingHTTPServer 会并发处理请求，所以这里使用 lock 保护共享状态。
    """

    def __init__(self, base_dir: str, task_timeout: float = 0, max_attempts: int = 0):
        self.base_dir = abs_path(base_dir)
        self.tmp_dir = os.path.join(self.base_dir, 'mr-tmp')
        ensure_dir(self.tmp_dir)

        self.task_timeout = task_timeout
        self.max_attempts = max_attempts

        self.jobs: Dict[str, Dict[str, Any]] = {}
        self.lock = threading.Lock()
        self.start_time = time.time()

    def submit_job(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """接收一个新作业。

        调用来源：
        client.py -> POST /jobs -> MasterHandler.do_POST -> submit_job()

        主要流程：
        1. 检查输入路径、mapper、reducer 是否存在；
        2. 创建 job_id 和临时目录；
        3. 读取输入文件；
        4. 把输入切分成 num_mappers 个 split；
        5. 为每个 split 创建一个 map task；
        6. 把 job 保存到 self.jobs。
        """
        input_path = abs_path(req['input_path'])
        output_path = abs_path(req['output_path'])
        mapper_path = abs_path(req['mapper_path'])
        reducer_path = abs_path(req['reducer_path'])

        num_mappers = int(req.get('num_mappers', 2))
        num_reducers = max(1, int(req.get('num_reducers', 2)))

        enable_combine = bool(req.get('enable_combine', False))
        combiner_path = abs_path(req['combiner_path']) if req.get('combiner_path') else None

        split_mode = req.get('split_mode', 'lines')
        split_size = int(req.get('split_size', 0))
        compress_shuffle = bool(req.get('compress_shuffle', False))

        for path, name in [
            (input_path, 'input_path'),
            (mapper_path, 'mapper_path'),
            (reducer_path, 'reducer_path'),
        ]:
            if not os.path.exists(path):
                raise FileNotFoundError(f'{name} not found: {path}')

        if enable_combine and combiner_path and not os.path.exists(combiner_path):
            raise FileNotFoundError(f'combiner_path not found: {combiner_path}')

        # 每个 job 都有独立目录，避免多个作业的中间文件混在一起。
        job_id = f"job-{uuid.uuid4().hex[:8]}"
        job_dir = os.path.join(self.tmp_dir, job_id)
        split_dir = os.path.join(job_dir, 'splits')
        intermediate_dir = os.path.join(job_dir, 'intermediate')
        reduce_dir = os.path.join(job_dir, 'reduce')
        for directory in [split_dir, intermediate_dir, reduce_dir]:
            ensure_dir(directory)

        # 基础版按行读取输入文件。
        # 后续如果要支持超大文件，可以改成按块读取。
        with open(input_path, 'r', encoding='utf-8') as f:
            lines = [line.rstrip('\n') for line in f]

        if num_mappers <= 0:
            file_size = os.path.getsize(input_path)
            num_mappers = max(1, (file_size + 65535) // 65536)
            num_mappers = min(num_mappers, max(len(lines), 1))

        split_files = self._write_splits(lines, num_mappers, split_dir, split_mode, split_size)

        # 为每个 split 创建一个 map task。
        map_tasks = []
        for index, split_file in enumerate(split_files):
            map_tasks.append({
                'job_id': job_id,
                'task_id': f'map-{index}',
                'type': 'map',
                'status': 'pending',
                'attempts': 0,
                'worker_id': None,
                'input_file': split_file,
                'mapper_path': mapper_path,
                'num_reducers': num_reducers,
                'intermediate_dir': intermediate_dir,
                'enable_combine': enable_combine and bool(combiner_path),
                'combiner_path': combiner_path,
                'compress_shuffle': compress_shuffle,
                'created_at': time.time(),
                'started_at': None,
                'finished_at': None,
                'error': None,
                'output_files': {},
            })

        reduce_tasks = self._create_reduce_tasks_blocked(
            job_id, num_reducers, reducer_path, reduce_dir
        )

        job = {
            'job_id': job_id,
            'status': 'running',
            'phase': 'map',
            'input_path': input_path,
            'output_path': output_path,
            'mapper_path': mapper_path,
            'reducer_path': reducer_path,
            'num_mappers': num_mappers,
            'num_reducers': num_reducers,
            'input_lines': len(lines),
            'job_dir': job_dir,
            'intermediate_dir': intermediate_dir,
            'reduce_dir': reduce_dir,
            'map_tasks': map_tasks,
            'reduce_tasks': reduce_tasks,
            'created_at': time.time(),
            'finished_at': None,
            'error': None,
            'metrics': {
                'map_start': None,
                'map_end': None,
                'reduce_start': None,
                'reduce_end': None,
                'intermediate_records': 0,
                'intermediate_bytes': 0,
                'combine_before_records': 0,
                'combine_after_records': 0,
            },
        }

        with self.lock:
            self.jobs[job_id] = job

        return self._job_summary(job)

    def _write_splits(
        self,
        lines: List[str],
        num_mappers: int,
        split_dir: str,
        split_mode: str = 'lines',
        split_size: int = 0,
    ) -> List[str]:
        split_files = []
        total = len(lines)

        if split_mode == 'bytes' and split_size > 0:
            current: List[str] = []
            current_bytes = 0
            index = 0
            for line in lines:
                line_bytes = len(line.encode('utf-8')) + 1
                if current and current_bytes + line_bytes > split_size:
                    split_files.append(self._write_one_split(current, index, split_dir))
                    current = []
                    current_bytes = 0
                    index += 1
                current.append(line)
                current_bytes += line_bytes
            if current:
                split_files.append(self._write_one_split(current, index, split_dir))
        else:
            chunk_size = max(1, (total + num_mappers - 1) // num_mappers) if total else 1
            for index in range(num_mappers):
                start = index * chunk_size
                end = min(start + chunk_size, total)
                chunk = lines[start:end]
                if not chunk:
                    continue
                split_files.append(self._write_one_split(chunk, index, split_dir))

        return split_files

    @staticmethod
    def _write_one_split(chunk: List[str], index: int, split_dir: str) -> str:
        split_file = os.path.join(split_dir, f'split-{index}.txt')
        with open(split_file, 'w', encoding='utf-8') as f:
            for line in chunk:
                f.write(line + '\n')
        return split_file

    def get_task(self, worker_id: str) -> Dict[str, Any]:
        with self.lock:
            if self.task_timeout > 0:
                self._check_timeouts_locked()
            for job in self.jobs.values():
                if job['status'] != 'running':
                    continue

                self._advance_job_locked(job)

                if job['phase'] == 'map':
                    task = self._claim_next_task(job['map_tasks'], worker_id)
                    if task:
                        return {'has_task': True, 'task': self._public_task(task)}

                elif job['phase'] == 'reduce':
                    task = self._claim_next_task(job['reduce_tasks'], worker_id)
                    if task:
                        return {'has_task': True, 'task': self._public_task(task)}

            return {'has_task': False, 'message': 'no pending task'}

    def _check_timeouts_locked(self) -> None:
        now = time.time()
        for job in self.jobs.values():
            if job['status'] != 'running':
                continue
            for tasks in [job['map_tasks'], job['reduce_tasks']]:
                for task in tasks:
                    if task['status'] not in ('running',):
                        continue
                    if task['started_at'] and now - task['started_at'] > self.task_timeout:
                        task['status'] = 'pending'
                        task['worker_id'] = None
                        task['started_at'] = None
                        task['error'] = 'task timed out'

    def mark_done(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            job = self._require_job(req['job_id'])
            task = self._require_task(job, req['task_id'])

            task['status'] = 'done'
            task['finished_at'] = time.time()
            task['worker_id'] = req.get('worker_id', task.get('worker_id'))

            if task['type'] == 'map':
                task['output_files'] = req.get('output_files', {})
                m = job['metrics']
                if m['map_start'] is None:
                    m['map_start'] = time.time()
                m['map_end'] = time.time()
                m['intermediate_records'] += int(req.get('intermediate_records', 0) or 0)
                m['intermediate_bytes'] += int(req.get('intermediate_bytes', 0) or 0)
                m['combine_before_records'] += int(req.get('combine_before_records', 0) or 0)
                m['combine_after_records'] += int(req.get('combine_after_records', 0) or 0)
            elif task['type'] == 'reduce':
                task['output_file'] = req.get('output_file')
                m = job['metrics']
                if m['reduce_start'] is None:
                    m['reduce_start'] = time.time()
                m['reduce_end'] = time.time()

            self._advance_job_locked(job)
            return self._job_summary(job)

    def mark_failed(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            job = self._require_job(req['job_id'])
            task = self._require_task(job, req['task_id'])

            task['attempts'] = int(task.get('attempts', 0))
            task['error'] = req.get('error', 'unknown error')

            if self.max_attempts > 0 and task['attempts'] >= self.max_attempts:
                task['status'] = 'failed'
                job['status'] = 'failed'
                job['error'] = f"task {task['task_id']} exceeded max_attempts({self.max_attempts}): {task['error']}"
            else:
                task['status'] = 'pending'
                task['worker_id'] = None
                task['started_at'] = None

            return self._job_summary(job)

    def job_status(self, job_id: str) -> Dict[str, Any]:
        """返回 job 摘要状态，供 client.py status 或 --wait 查询。"""
        with self.lock:
            job = self._require_job(job_id)
            self._advance_job_locked(job)
            return self._job_summary(job)

    def _claim_next_task(self, tasks: List[Dict[str, Any]], worker_id: str) -> Dict[str, Any] | None:
        """领取一个 pending 任务，把它标记为 running。"""
        for task in tasks:
            if task['status'] == 'pending':
                task['status'] = 'running'
                task['worker_id'] = worker_id
                task['attempts'] += 1
                task['started_at'] = time.time()
                return task
        return None

    def _advance_job_locked(self, job: Dict[str, Any]) -> None:
        if job['status'] != 'running':
            return

        if job['phase'] == 'map' and all(t['status'] == 'done' for t in job['map_tasks']):
            job['metrics']['reduce_start'] = time.time()
            for task in job['reduce_tasks']:
                files = []
                for map_task in job['map_tasks']:
                    output_files = map_task.get('output_files', {})
                    path = output_files.get(str(task['reducer_id'])) or output_files.get(task['reducer_id'])
                    if path:
                        files.append(path)
                task['input_files'] = files
                task['status'] = 'pending'
            job['phase'] = 'reduce'

        if (
            job['phase'] == 'reduce'
            and job['reduce_tasks']
            and all(t['status'] == 'done' for t in job['reduce_tasks'])
        ):
            job['metrics']['reduce_end'] = time.time()
            self._finalize_job(job)

    def _create_reduce_tasks_blocked(
        self,
        job_id: str,
        num_reducers: int,
        reducer_path: str,
        reduce_dir: str,
    ) -> List[Dict[str, Any]]:
        tasks = []
        for reducer_id in range(num_reducers):
            tasks.append({
                'job_id': job_id,
                'task_id': f'reduce-{reducer_id}',
                'type': 'reduce',
                'status': 'blocked',
                'attempts': 0,
                'worker_id': None,
                'reducer_id': reducer_id,
                'reducer_path': reducer_path,
                'input_files': [],
                'reduce_dir': reduce_dir,
                'created_at': time.time(),
                'started_at': None,
                'finished_at': None,
                'error': None,
                'output_file': None,
            })
        return tasks

    def _finalize_job(self, job: Dict[str, Any]) -> None:
        """合并所有 reduce 输出，生成最终 output_path。

        当前实现会把每个 reduce part 的内容读入列表，再按 key 全局排序。
        这样 wordcount 输出稳定，方便验收和演示。
        """
        ensure_dir(os.path.dirname(job['output_path']) or '.')

        parts = sorted(job['reduce_tasks'], key=lambda t: int(t['reducer_id']))
        lines = []

        for task in parts:
            part_path = task.get('output_file')
            if not part_path or not os.path.exists(part_path):
                job['status'] = 'failed'
                job['error'] = f'missing reduce output for {task["task_id"]}'
                return

            with open(part_path, 'r', encoding='utf-8') as part:
                lines.extend(line for line in part if line.strip())

        # 为了演示和测试稳定，将最终结果按 key 做一次全局排序。
        lines.sort(key=lambda line: line.split('\t', 1)[0])

        with open(job['output_path'], 'w', encoding='utf-8') as out:
            out.writelines(lines)

        job['status'] = 'done'
        job['phase'] = 'done'
        job['finished_at'] = time.time()

    def _require_job(self, job_id: str) -> Dict[str, Any]:
        """根据 job_id 找 job，找不到就抛错。"""
        if job_id not in self.jobs:
            raise KeyError(f'job not found: {job_id}')
        return self.jobs[job_id]

    def _require_task(self, job: Dict[str, Any], task_id: str) -> Dict[str, Any]:
        """在一个 job 的 map/reduce 任务中查找指定 task。"""
        for task in job['map_tasks'] + job['reduce_tasks']:
            if task['task_id'] == task_id:
                return task
        raise KeyError(f'task not found: {task_id}')

    def _public_task(self, task: Dict[str, Any]) -> Dict[str, Any]:
        """把任务返回给 worker 前，去掉 master 内部管理字段。"""
        return {
            k: v
            for k, v in task.items()
            if k not in {'status', 'worker_id', 'created_at', 'started_at', 'finished_at', 'error'}
        }

    def _job_summary(self, job: Dict[str, Any]) -> Dict[str, Any]:
        def counts(tasks: List[Dict[str, Any]]) -> Dict[str, int]:
            return {
                'blocked': sum(1 for t in tasks if t['status'] == 'blocked'),
                'pending': sum(1 for t in tasks if t['status'] == 'pending'),
                'running': sum(1 for t in tasks if t['status'] == 'running'),
                'done': sum(1 for t in tasks if t['status'] == 'done'),
                'failed': sum(1 for t in tasks if t['status'] == 'failed'),
            }

        m = job.get('metrics', {})
        map_start = m.get('map_start')
        map_end = m.get('map_end')
        reduce_start = m.get('reduce_start')
        reduce_end = m.get('reduce_end')
        total_time = round(job['finished_at'] - job['created_at'], 3) if job.get('finished_at') else None
        map_time = round(map_end - map_start, 3) if map_start and map_end else None
        reduce_time = round(reduce_end - reduce_start, 3) if reduce_start and reduce_end else None
        combine_records = m.get('combine_before_records', 0)
        combine_after = m.get('combine_after_records', 0)
        compression_ratio = round(m['intermediate_bytes'] / max(1, combine_after * 40), 3) if combine_after else None

        total_lines = job.get('input_lines', 0)
        lines_per_second = round(total_lines / total_time, 1) if total_time and total_lines else None

        return {
            'job_id': job['job_id'],
            'status': job['status'],
            'phase': job['phase'],
            'output_path': job['output_path'],
            'num_mappers': job['num_mappers'],
            'num_reducers': job['num_reducers'],
            'input_lines': job.get('input_lines', 0),
            'map_tasks': counts(job['map_tasks']),
            'reduce_tasks': counts(job['reduce_tasks']),
            'created_at': job['created_at'],
            'finished_at': job['finished_at'],
            'error': job['error'],
            'metrics': {
                'total_time': total_time,
                'map_time': map_time,
                'reduce_time': reduce_time,
                'intermediate_records': m.get('intermediate_records', 0),
                'intermediate_bytes': m.get('intermediate_bytes', 0),
                'combine_before_records': combine_records,
                'combine_after_records': combine_after,
                'compression_ratio': compression_ratio,
                'lines_per_second': lines_per_second,
            },
        }


class MasterHandler(BaseHTTPRequestHandler):
    state: MasterState

    def log_message(self, fmt: str, *args) -> None:
        print(f'[master] {self.address_string()} - {fmt % args}')

    def do_GET(self) -> None:
        try:
            parsed = urlparse(self.path)

            if parsed.path == '/' or parsed.path == '':
                self.send_response(302)
                self.send_header('Location', '/dashboard')
                self.end_headers()
                return

            if parsed.path == '/favicon.ico':
                self.send_response(204)
                self.end_headers()
                return

            if parsed.path == '/health':
                write_json(self, 200, {
                    'ok': True,
                    'uptime': time.time() - self.state.start_time,
                })
                return

            if parsed.path == '/dashboard':
                self._send_dashboard()
                return

            if parsed.path == '/metrics':
                self._send_metrics_json()
                return

            if parsed.path == '/task':
                query = parse_qs(parsed.query)
                worker_id = query.get('worker_id', ['unknown-worker'])[0]
                write_json(self, 200, self.state.get_task(worker_id))
                return

            if parsed.path.startswith('/jobs/'):
                job_id = parsed.path.split('/')[-1]
                write_json(self, 200, self.state.job_status(job_id))
                return

            write_json(self, 404, {'error': 'not found'})

        except Exception as exc:
            write_json(self, 500, {'error': str(exc)})

    def _send_metrics_json(self) -> None:
        with self.state.lock:
            results = {}
            for job_id, job in self.state.jobs.items():
                results[job_id] = self.state._job_summary(job)
        write_json(self, 200, results)

    @staticmethod
    def _progress_bar(done: int, total: int) -> str:
        pct = round(done / total * 100) if total else 0
        return f'<span class="progress-bar"><span class="progress-fill" style="width:{pct}%"></span></span> {done}/{total}'

    def _send_dashboard(self) -> None:
        with self.state.lock:
            jobs_data = []
            for job_id, job in self.state.jobs.items():
                summary = self.state._job_summary(job)
                jobs_data.append(summary)

        html = self._build_dashboard_html(jobs_data)
        body = html.encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _build_dashboard_html(self, jobs_data: List[Dict[str, Any]]) -> str:
        job_rows = ''
        for j in jobs_data:
            metrics = j.get('metrics', {})
            total_time = metrics.get('total_time') or '-'
            map_time = metrics.get('map_time') or '-'
            reduce_time = metrics.get('reduce_time') or '-'
            intermediate_records = metrics.get('intermediate_records', 0)
            intermediate_bytes = metrics.get('intermediate_bytes', 0)
            combine_before = metrics.get('combine_before_records', 0)
            combine_after = metrics.get('combine_after_records', 0)
            compression_ratio = metrics.get('compression_ratio') or '-'
            lines_per_second = metrics.get('lines_per_second') or '-'
            input_lines = j.get('input_lines', 0)

            status_color = {'running': '#f0ad4e', 'done': '#5cb85c', 'failed': '#d9534f'}.get(j['status'], '#999')
            phase_color = {'map': '#5bc0de', 'reduce': '#f0ad4e', 'done': '#5cb85c'}.get(j['phase'], '#999')

            map_t = j['map_tasks']
            map_total = sum(v for k, v in map_t.items() if k != 'blocked')
            map_done = map_t.get('done', 0)
            map_bar = self._progress_bar(map_done, map_total or 1)

            reduce_t = j['reduce_tasks']
            reduce_total = sum(v for k, v in reduce_t.items() if k != 'blocked')
            reduce_done = reduce_t.get('done', 0)
            reduce_blocked = reduce_t.get('blocked', 0)
            reduce_bar = self._progress_bar(reduce_done, reduce_total or 1)

            shuffle_kb = round(intermediate_bytes / 1024, 1)

            job_rows += f'''
            <div class="job-card">
                <div class="job-header">
                    <span class="job-id">{j['job_id']}</span>
                    <span class="badge" style="background:{status_color}">{j['status']}</span>
                    <span class="badge" style="background:{phase_color}">{j['phase']}</span>
                </div>
                <div class="job-body">
                    <div class="metric-row">
                        <span class="metric-label">Input Lines</span>
                        <span class="metric-value">{input_lines}</span>
                    </div>
                    <div class="metric-row">
                        <span class="metric-label">Mappers / Reducers</span>
                        <span class="metric-value">{j['num_mappers']} / {j['num_reducers']}</span>
                    </div>
                    <div class="section-title">Map Tasks {map_bar}</div>
                    <div class="task-stats">
                        <span class="stat pending">⏳ {map_t.get('pending', 0)}</span>
                        <span class="stat running">🔄 {map_t.get('running', 0)}</span>
                        <span class="stat done">✅ {map_done}</span>
                        <span class="stat failed">❌ {map_t.get('failed', 0)}</span>
                    </div>
                    <div class="section-title">Reduce Tasks {reduce_bar}</div>
                    <div class="task-stats">
                        <span class="stat blocked">🔒 {reduce_blocked}</span>
                        <span class="stat pending">⏳ {reduce_t.get('pending', 0)}</span>
                        <span class="stat running">🔄 {reduce_t.get('running', 0)}</span>
                        <span class="stat done">✅ {reduce_done}</span>
                        <span class="stat failed">❌ {reduce_t.get('failed', 0)}</span>
                    </div>
                    <div class="section-title">Performance Metrics</div>
                    <div class="metrics-grid">
                        <div class="metric-cell"><span class="metric-label">Total Time</span><span class="metric-value">{total_time}s</span></div>
                        <div class="metric-cell"><span class="metric-label">Map Time</span><span class="metric-value">{map_time}s</span></div>
                        <div class="metric-cell"><span class="metric-label">Reduce Time</span><span class="metric-value">{reduce_time}s</span></div>
                        <div class="metric-cell"><span class="metric-label">Throughput</span><span class="metric-value">{lines_per_second} lines/s</span></div>
                        <div class="metric-cell"><span class="metric-label">Shuffle Size</span><span class="metric-value">{shuffle_kb} KB</span></div>
                        <div class="metric-cell"><span class="metric-label">Intermediate Records</span><span class="metric-value">{intermediate_records}</span></div>
                        <div class="metric-cell"><span class="metric-label">Combine: Before→After</span><span class="metric-value">{combine_before} → {combine_after}</span></div>
                        <div class="metric-cell"><span class="metric-label">Compression Ratio</span><span class="metric-value">{compression_ratio}</span></div>
                    </div>
                </div>
            </div>'''

        uptime = round(time.time() - self.state.start_time, 1)

        return f'''<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta http-equiv="refresh" content="1">
<title>MapReduce Dashboard</title>
<style>
* {{ margin: 0; padding: 0; box-sizing: border-box; }}
body {{ font-family: 'Segoe UI', 'Microsoft YaHei', sans-serif; background: #1a1a2e; color: #e0e0e0; padding: 20px; }}
.header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px; padding: 16px 24px; background: #16213e; border-radius: 12px; }}
.header h1 {{ font-size: 24px; color: #e94560; }}
.header .uptime {{ color: #0f3460; background: #e0e0e0; padding: 6px 14px; border-radius: 20px; font-size: 13px; }}
.job-card {{ background: #16213e; border-radius: 12px; margin-bottom: 20px; overflow: hidden; }}
.job-header {{ display: flex; align-items: center; gap: 12px; padding: 12px 20px; background: #0f3460; }}
.job-id {{ font-family: monospace; font-size: 15px; font-weight: 600; }}
.badge {{ padding: 3px 12px; border-radius: 12px; font-size: 12px; font-weight: 600; color: #fff; }}
.job-body {{ padding: 16px 20px; }}
.metric-row {{ display: flex; justify-content: space-between; padding: 4px 0; }}
.section-title {{ margin-top: 14px; margin-bottom: 6px; font-weight: 600; color: #e94560; font-size: 14px; }}
.task-stats {{ display: flex; gap: 16px; margin-bottom: 4px; }}
.stat {{ font-size: 13px; }}
.stat.blocked {{ color: #888; }}
.stat.pending {{ color: #f0ad4e; }}
.stat.running {{ color: #5bc0de; }}
.stat.done {{ color: #5cb85c; }}
.stat.failed {{ color: #d9534f; }}
.metrics-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-top: 8px; }}
.metric-cell {{ background: #0f3460; padding: 8px 12px; border-radius: 8px; display: flex; flex-direction: column; }}
.metric-label {{ font-size: 11px; color: #888; }}
.metric-value {{ font-size: 15px; font-weight: 600; color: #e0e0e0; margin-top: 2px; }}
.progress-bar {{ display: inline-block; width: 120px; height: 14px; background: #333; border-radius: 7px; vertical-align: middle; margin-left: 8px; overflow: hidden; }}
.progress-fill {{ height: 100%; background: #5cb85c; border-radius: 7px; transition: width 0.3s; }}
.footer {{ text-align: center; color: #555; font-size: 12px; margin-top: 20px; }}
</style>
</head>
<body>
<div class="header">
    <h1>MapReduce Dashboard</h1>
    <span class="uptime">Uptime: {uptime}s</span>
</div>
{job_rows if job_rows else '<div class="job-card"><div class="job-body" style="text-align:center;padding:40px;color:#888;">No jobs submitted yet</div></div>'}
<div class="footer">Auto-refresh every 1s | Master: {self.address_string()}</div>
</body>
</html>'''

    def do_POST(self) -> None:
        """处理 POST 请求。

        支持：
        - POST /jobs
        - POST /task_done
        - POST /task_failed
        - POST /shutdown
        """
        try:
            parsed = urlparse(self.path)

            if parsed.path == '/jobs':
                write_json(self, 200, self.state.submit_job(read_json_body(self)))
                return

            if parsed.path == '/task_done':
                write_json(self, 200, self.state.mark_done(read_json_body(self)))
                return

            if parsed.path == '/task_failed':
                write_json(self, 200, self.state.mark_failed(read_json_body(self)))
                return

            if parsed.path == '/shutdown':
                write_json(self, 200, {'ok': True, 'message': 'master shutting down'})
                threading.Thread(target=self.server.shutdown, daemon=True).start()
                return

            write_json(self, 404, {'error': 'not found'})

        except Exception as exc:
            write_json(self, 500, {'error': str(exc)})


def main() -> None:
    parser = argparse.ArgumentParser(description='Distributed MapReduce master / JobTracker')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8000)
    parser.add_argument('--base-dir', default='.')
    parser.add_argument('--task-timeout', type=float, default=0,
                        help='max seconds for a task before being marked as timed out; 0 disables timeout')
    parser.add_argument('--max-attempts', type=int, default=0,
                        help='max retry attempts per task; 0 means unlimited retries')
    args = parser.parse_args()

    MasterHandler.state = MasterState(
        args.base_dir,
        task_timeout=args.task_timeout,
        max_attempts=args.max_attempts,
    )

    # ThreadingHTTPServer 表示可以并发处理多个 HTTP 请求。
    server = ThreadingHTTPServer((args.host, args.port), MasterHandler)
    print(f'[master] serving on http://{args.host}:{args.port}')

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        print('[master] stopped')


if __name__ == '__main__':
    main()
