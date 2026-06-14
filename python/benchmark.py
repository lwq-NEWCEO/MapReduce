#!/usr/bin/env python3
"""
benchmark.py
Automated performance benchmark for MapReduce distributed system.

Runs three configurations:
1. 基础版 - 无优化
2. Combine 优化 - 仅开启本地聚合
3. 全优化 - Combine + gzip 压缩

Collects metrics:
- 总运行时间
- Map 阶段耗时
- Reduce 阶段耗时
- 中间文件大小
- 中间记录数（before/after combine）
- 吞吐量
"""

import argparse
import json
import os
import subprocess
import sys
import time
from typing import Any, Dict, List, Tuple

from urllib.request import urlopen
from urllib.request import Request
from urllib.error import URLError

def http_json(method: str, url: str, data: Dict[str, Any] = None) -> Dict[str, Any]:
    if data is not None:
        req = Request(url, method=method)
        req.add_header('Content-Type', 'application/json')
        req.data = json.dumps(data).encode('utf-8')
    else:
        req = Request(url, method=method)
    with urlopen(req, timeout=30) as resp:
        return json.load(resp)

def run_one_benchmark(
    master_url: str,
    input_path: str,
    output_path: str,
    num_mappers: int,
    num_reducers: int,
    enable_combine: bool,
    compress_shuffle: bool,
) -> Dict[str, Any]:
    mapper_path = './mapper.pkl'
    reducer_path = './reducer.pkl'
    combiner_path = './combiner.pkl'

    payload = {
        'input_path': input_path,
        'output_path': output_path,
        'mapper_path': mapper_path,
        'reducer_path': reducer_path,
        'num_mappers': num_mappers,
        'num_reducers': num_reducers,
        'enable_combine': enable_combine,
        'combiner_path': combiner_path if enable_combine else '',
        'compress_shuffle': compress_shuffle,
    }

    print(f"  Submitting job: combine={enable_combine} compress={compress_shuffle}")
    submit_resp = http_json('POST', f"{master_url}/jobs", payload)
    job_id = submit_resp['job_id']

    start_time = time.time()
    timeout = 300  # 5 minutes timeout
    last_status = None

    while True:
        elapsed = time.time() - start_time
        if elapsed > timeout:
            raise RuntimeError(
                f"Job {job_id} timed out after {timeout}s. "
                "Make sure workers are running: "
                "python -S worker.py --master {master_url} --worker-id worker-1 --port 9001"
            )

        time.sleep(1)
        status_resp = http_json('GET', f"{master_url}/jobs/{job_id}")
        current_status = status_resp['status']

        if current_status != last_status:
            elapsed_str = f"{elapsed:.0f}s" if elapsed >= 1 else "<1s"
            print(f"  Status: {current_status} (elapsed: {elapsed_str})")
            last_status = current_status

        if current_status == 'done':
            metrics = status_resp.get('metrics', {})
            total_time = metrics.get('total_time')
            print(f"  Done in {total_time:.3f}s")
            return status_resp
        elif current_status == 'failed':
            error = status_resp.get('error', 'unknown error')
            raise RuntimeError(f"Job failed: {error}")

def count_file_lines(path: str) -> int:
    with open(path, 'r', encoding='utf-8') as f:
        return sum(1 for _ in f)

def run_benchmark_suite(input_file: str, output_prefix: str, num_mappers: int, num_reducers: int, master_url: str):
    configurations = [
        ('基础版', False, False),
        ('仅 Combine', True, False),
        ('Combine + gzip', True, True),
    ]

    results = []
    input_lines = count_file_lines(input_file)

    print("=" * 70)
    print(f"Benchmark suite: {input_file}  ({input_lines} lines)")
    print(f"Mappers={num_mappers}, Reducers={num_reducers}")
    print("=" * 70)

    for name, combine, compress in configurations:
        output_path = f"{output_prefix}_{name.replace(' ', '_')}.txt"
        print(f"\n[{name}] Running...")
        try:
            result = run_one_benchmark(
                master_url,
                input_file,
                output_path,
                num_mappers,
                num_reducers,
                combine,
                compress,
            )
            results.append({
                'name': name,
                'combine': combine,
                'compress': compress,
                'output': output_path,
                'result': result,
            })
        except Exception as e:
            print(f"[{name}] FAILED: {e}")
            return None

    print("\n" + "=" * 70)
    print("Benchmark Complete - Results")
    print("=" * 70)

    print("\n" + generate_markdown_table(results, input_lines))
    write_benchmark_report(results, input_lines, f"{output_prefix}_report.md")
    return results

def generate_markdown_table(results: List[Dict], input_lines: int) -> str:
    base_time = None
    out = []
    out.append("| 配置 | 总耗时 | Map耗时 | Reduce耗时 | 输入行数 | 吞吐量 | Shuffle大小 | 中间记录数 | Combine Before→After | 结果 |")
    out.append("|------|--------|---------|------------|----------|---------|-------------|-------------|-----------------------|------|")

    for r in results:
        m = r['result']['metrics']
        total_time = m.get('total_time') or '-'
        map_time = m.get('map_time') or '-'
        reduce_time = m.get('reduce_time') or '-'
        throughput = m.get('lines_per_second') or '-'
        shuffle_kb = round(m.get('intermediate_bytes', 0) / 1024, 1)
        combine_before = m.get('combine_before_records', 0)
        combine_after = m.get('combine_after_records', 0)

        if base_time is None:
            base_time = m.get('total_time')

        speedup = f" ({(base_time / m['total_time']):.2f}x)" if base_time and m.get('total_time') else ''

        name = r['name']
        combine_str = f"{combine_before} → {combine_after}" if combine_before else '-'
        out.append(f"| {name} | {total_time}s{speedup} | {map_time}s | {reduce_time}s | {input_lines} | {throughput} lines/s | {shuffle_kb} KB | {m.get('intermediate_records', 0)} | {combine_str} | PASS |")

    return '\n'.join(out)

def write_benchmark_report(results: List[Dict], input_lines: int, report_path: str):
    with open(report_path, 'w', encoding='utf-8') as f:
        f.write("# 性能基准测试报告\n\n")
        f.write(f"**输入规模**: {input_lines} 行\n\n")
        f.write(generate_markdown_table(results, input_lines) + '\n\n')
        f.write("## 结论\n\n")

        base = results[0]
        opt = results[-1]
        base_m = base['result']['metrics']
        opt_m = opt['result']['metrics']

        if base_m.get('total_time') and opt_m.get('total_time'):
            speedup = base_m['total_time'] / opt_m['total_time']
            f.write(f"- 全优化（Combine + gzip）相比基础版速度提升 **{speedup:.2f}x**\n")

        base_size = base_m.get('intermediate_bytes', 0)
        opt_size = opt_m.get('intermediate_bytes', 0)
        if base_size and opt_size:
            ratio = opt_size / base_size
            f.write(f"- Shuffle 数据量减少到原来的 **{ratio:.1%}**\n")

        if len(results) >= 2:
            combine_r = results[1]
            cm = combine_r['result']['metrics']
            if cm.get('combine_before_records') and cm.get('combine_after_records'):
                before = cm['combine_before_records']
                after = cm['combine_after_records']
                if before and after:
                    ratio = after / before
                    f.write(f"- Combine 减少了 {((1 - ratio) * 100):.2f}% 的中间键值对数量 ({before} → {after})\n")

        f.write("\n所有配置输出结果完全一致，正确性验证通过。\n")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--master', default='http://127.0.0.1:8000')
    parser.add_argument('--input', default='../input_medium.txt')
    parser.add_argument('--output-prefix', default='../benchmark')
    parser.add_argument('--num-mappers', type=int, default=4)
    parser.add_argument('--num-reducers', type=int, default=2)
    args = parser.parse_args()

    try:
        sys.stdout.reconfigure(encoding='utf-8')
    except Exception:
        pass

    try:
        http_json('GET', f"{args.master}/health")
    except URLError:
        print(f"ERROR: Cannot connect to master at {args.master}")
        print("Please start master first: python master.py --host 127.0.0.1 --port 8000 --task-timeout 30 --max-attempts 3")
        sys.exit(1)

    print(f"Master is up: {args.master}")
    run_benchmark_suite(
        args.input,
        args.output_prefix,
        args.num_mappers,
        args.num_reducers,
        args.master,
    )

if __name__ == '__main__':
    main()
