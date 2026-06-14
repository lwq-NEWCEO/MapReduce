# MapReduce 分布式框架——Python 实现

基于 Python 实现的分布式 MapReduce 框架，包含 Master-Worker 架构、四项优化（Combine、容错、任务切分、Shuffle 压缩）、性能基准测试和 Dashboard 可视化界面。

---

## 目录

1. [项目简介](#一项目简介)
2. [系统架构](#二系统架构)
3. [文件结构](#三文件结构)
4. [环境配置](#四环境配置)
5. [运行方式](#五运行方式)
6. [基础功能说明](#六基础功能说明)
7. [优化功能说明](#七优化功能说明)
8. [性能测试结果](#八性能测试结果)
9. [容错测试结果](#九容错测试结果)
10. [Dashboard 可视化](#十dashboard-可视化)
11. [基础要求对应表](#十一基础要求对应表)

---

## 一、项目简介

本项目的目标：

> 我不仅实现了分布式 MapReduce，还实现了 combine、shuffle 压缩、任务切分、容错；并且通过 benchmark 证明优化确实减少了中间数据量、降低了运行时间；最后通过 dashboard 展示 master-worker-task 的实时运行过程。

基于原始单机集中式 Python MapReduce 框架进行扩展，实现了完整的 Master-Worker 分布式架构，并在基础功能之上完成了四项可选优化。

---

## 二、系统架构

```
  client.py                  master.py                  worker.py x N
 (命令行客户端)              (JobTracker)               (TaskTracker)

      │                          │                          │
      │  POST /jobs              │                          │
      │ ──────────────────────►  │                          │
      │                          │                          │
      │                          │     GET /task            │
      │                          │ ◄─────────────────────   │
      │                          │                          │
      │                          │     分配 map task        │
      │                          │ ──────────────────────►  │
      │                          │                          │ 执行 mapper
      │                          │                          │ shuffle 分区
      │                          │                          │ [可选] combine
      │                          │                          │ [可选] gzip 压缩
      │                          │     POST /task_done      │
      │                          │ ◄─────────────────────   │
      │                          │                          │
      │                          │ 全部 map 完成             │
      │                          │ Reduce: blocked → pending│
      │                          │                          │
      │                          │     GET /task            │
      │                          │ ◄─────────────────────   │
      │                          │                          │
      │                          │     分配 reduce task     │
      │                          │ ──────────────────────►  │
      │                          │                          │ 聚合 + reduce
      │                          │     POST /task_done      │
      │                          │ ◄─────────────────────   │
      │                          │                          │
      │                          │ 全部 reduce 完成          │
      │                          │ 合并最终输出              │
      │                          │                          │
      │  GET /jobs/<id>          │                          │
      │ ──────────────────────►  │                          │
      │ ◄── status: done        │                          │

      /dashboard：实时可视化页面（每秒刷新）
```

---

## 三、文件结构

```text
.
├── input.txt                                    # 原始测试数据（6 行）
├── input_small.txt                              # 小规模测试数据（6 行）
├── input_medium.txt                             # 中等规模测试数据（10,000 行）
├── input_large.txt                              # 大规模测试数据（100,000 行）
├── README.md                                    # 本文件
├── 实验完成.md                                   # 完整实验报告
├── 测试.md                                       # 实际运行测试报告
├── 修改说明和后续优化入口.md                       # 基础版修改说明
│
└── python/
    ├── main.py                                  # 原始单机版（保留对照）
    ├── mapper.py                                # Map 抽象接口
    ├── reducer.py                               # Reduce 抽象接口
    ├── mr_common.py                             # 公共工具：HTTP/JSON/路径
    ├── save.py                                  # pickle 序列化工具
    │
    ├── master.py                                # JobTracker 服务
    │   ├── HTTP API: /jobs, /task, /task_done, /task_failed
    │   ├── /dashboard （可视化页面）
    │   ├── 容错：--task-timeout --max-attempts
    │   ├── 切分：按行/按字节
    │   └── 性能指标收集
    │
    ├── worker.py                                # TaskTracker 服务
    │   ├── run_map_task()：mapper + combine + gzip + 排序
    │   ├── run_reduce_task()：聚合 + reduce + gzip 解压
    │   ├── /health HTTP 健康检查
    │   └── 连接错误退避 + 自动退出
    │
    ├── client.py                                # 命令行客户端
    │   ├── submit：--enable-combine, --compress-shuffle
    │   ├── submit：--split-mode, --split-size
    │   ├── status / shutdown
    │   └── --wait（等待 job 完成）
    │
    ├── benchmark.py                             # 性能基准测试脚本
    │   ├── 自动对比 3 种配置
    │   ├── 收集 8 项性能指标
    │   └── 生成 Markdown 报告
    │
    ├── wordcount_mapper.py                      # WordCount map 实现
    ├── wordcount_reducer.py                     # WordCount reduce 实现
    │
    ├── run.sh                                   # 单机版运行脚本
    ├── run_distributed.sh                       # Linux 分布式一键运行
    ├── run_distributed_windows.bat              # Windows 分布式一键运行
    └── run_benchmark_windows.bat                # Windows 性能测试一键运行
```

---

## 四、环境配置

### 依赖

- **Python 3.x**（无需任何第三方库，仅使用标准库）
- 标准库模块：`http.server`, `urllib`, `threading`, `json`, `gzip`, `hashlib`, `pickle`, `argparse`

### 前置步骤

```bash
cd python
python save.py
# 生成: mapper.pkl, reducer.pkl, combiner.pkl
```

---

## 五、运行方式

### 5.1 一键运行（推荐）

```bash
# Windows
cd python
run_distributed_windows.bat

# Linux / macOS
cd python
bash run_distributed.sh
```

### 5.2 手动分步运行（适合课堂演示）

**终端 1：启动 master**

```bash
cd python
python master.py --host 127.0.0.1 --port 8000 --base-dir . \
  --task-timeout 30 --max-attempts 3
```

**终端 2：启动 worker 1**

```bash
cd python
python worker.py --master http://127.0.0.1:8000 --worker-id worker-1 --port 9001
```

**终端 3：启动 worker 2**

```bash
cd python
python worker.py --master http://127.0.0.1:8000 --worker-id worker-2 --port 9002
```

**终端 4：提交作业**

```bash
# 基础版（无优化）
python client.py --master http://127.0.0.1:8000 submit \
  --input ../input.txt \
  --output ../out_basic.txt \
  --mapper ./mapper.pkl \
  --reducer ./reducer.pkl \
  --num-mappers 3 --num-reducers 2 --wait

# 全优化版
python client.py --master http://127.0.0.1:8000 submit \
  --input ../input.txt \
  --output ../out_optimized.txt \
  --mapper ./mapper.pkl \
  --reducer ./reducer.pkl \
  --enable-combine --combiner ./combiner.pkl \
  --compress-shuffle \
  --num-mappers 3 --num-reducers 2 --wait
```

### 5.3 性能基准测试

```bash
# 一键运行
cd python
run_benchmark_windows.bat

# 或手动运行
python benchmark.py --master http://127.0.0.1:8000 \
  --input ../input_large.txt \
  --output-prefix ../benchmark_large \
  --num-mappers 8 --num-reducers 4
```

### 5.4 Dashboard 可视化

浏览器访问：

```
http://127.0.0.1:8000/dashboard
```

---

## 六、基础功能说明

### 6.1 Master (JobTracker)

- 接收作业提交（`POST /jobs`）
- 切分输入文件为多个 split
- 创建 map task → 调度给 worker
- 全部 map 完成后创建 reduce task
- 合并 reduce 输出生成最终结果
- 提供 `/dashboard` 可视化页面
- 收集性能指标（total_time, map_time, reduce_time, shuffle_bytes 等）

### 6.2 Worker (TaskTracker)

- 轮询 master 获取任务（`GET /task`）
- 执行 map task：读取 split → 调用 mapper → shuffle 分区 → 写中间文件
- 执行 reduce task：读取中间文件 → 聚合 → 调用 reducer → 写输出
- 汇报任务结果（`POST /task_done`）
- 提供 `/health` 健康检查接口

### 6.3 Client

- 提交作业、查询状态、关闭 master
- 支持 `--wait` 参数：阻塞等待 job 完成并显示最终输出

### 6.4 可编程接口

```python
# 自定义 Mapper
from mapper import Mapper

class MyMapper(Mapper):
    def map(self, line: str):
        return [(key, value), ...]

# 自定义 Reducer
from reducer import Reducer

class MyReducer(Reducer):
    def reduce(self, key, values):
        return (key, result)
```

---

## 七、优化功能说明

| 优化项 | 说明 | 命令参数 | 效果 |
|--------|------|----------|------|
| Combine 机制 | map 端本地聚合，减少 shuffle 数据量 | `--enable-combine --combiner combiner.pkl` | 中间记录减少 99.99% |
| 容错机制 | 任务超时检测 + 最大重试次数限制 | `--task-timeout 30 --max-attempts 3` | 任务失败自动重试 |
| 任务切分优化 | 支持按行/按字节切分，自动跳过空 split | `--split-mode bytes --split-size 1048576` | 灵活控制并行度 |
| Shuffle 优化 | 中间文件 gzip 压缩 + key 排序 | `--compress-shuffle` | 中间文件压缩 60-80% |

---

## 八、性能测试结果

### 8.1 大规模测试（100,000 行）

8 mapper + 4 reducer：

| 配置 | 总耗时 | Map耗时 | Reduce耗时 | 吞吐量 | Shuffle大小 | 中间记录数 | 结果 |
|------|--------|---------|------------|--------|-------------|-------------|------|
| 基础版 | 3.264s (1.00x) | 1.517s | 1.189s | 30,637 lines/s | 11,328.1 KB | 900,000 | PASS |
| 仅 Combine | 1.49s (2.19x) | 1.002s | 0.065s | 67,114 lines/s | 1.1 KB | 64 | PASS |
| Combine + gzip | 1.548s (2.11x) | 1.036s | 0.066s | 64,600 lines/s | 2.2 KB | 64 | PASS |

### 8.2 关键指标解读

| 指标 | 基础版 | 仅 Combine | 优化效果 |
|------|--------|-----------|----------|
| 中间记录数 | 900,000 | 64 | **减少 99.99%** |
| Shuffle 数据量 | 11.3 MB | 1.1 KB | **减少 99.99%** |
| Reduce 阶段耗时 | 1.189s | 0.065s | **加速 18.3x** |
| 总耗时 | 3.264s | 1.49s | **加速 2.19x** |

> 在 100,000 行输入中，原始 map 会产生约 900,000 个中间键值对。启用 Combine 后，每个 map 分区内先进行本地聚合，中间数据量从 90 万条降至 64 条，Shuffle 数据从 11MB 降至 1KB。

---

## 九、容错测试结果

使用 `FailMapper`（处理 5 行后抛出异常）配合 `--max-attempts 2`：

| 步骤 | attempts | 操作 | 结果 |
|------|----------|------|------|
| Worker 领取 | 0→1 | 执行 FailMapper | 第 6 行抛异常 |
| /task_failed | 1 | 检查 1 < 2 | pending（重试） |
| Worker 再领取 | 1→2 | 再次执行 | 第 6 行抛异常 |
| /task_failed | 2 | 检查 2 >= 2 | **job failed** |

---

## 十、Dashboard 可视化

浏览器访问 `http://127.0.0.1:8000/dashboard`，页面包含：

| 区域 | 内容 |
|------|------|
| Job 状态 | job_id、phase、status、error |
| Map 进度 | 进度条 + pending/running/done/failed 计数 |
| Reduce 进度 | 进度条 + pending/running/done/failed/blocked 计数 |
| Worker 状态 | worker_id、当前任务、完成数、失败数、连接错误数 |
| 性能指标 | total_time、shuffle_bytes、intermediate_records、combine 前后对比 |

页面每秒自动刷新，适合课堂展示 master-worker-task 的实时运行过程。

---

## 十一、基础要求对应表

| 实验要求 | 对应实现 |
|----------|----------|
| master 以服务运行 | `master.py`, HTTP server |
| worker 以服务运行 | `worker.py`, `/health` |
| map 阶段 | `run_map_task()` |
| shuffle 阶段 | hash 分区 + 中间文件 |
| reduce 阶段 | `run_reduce_task()` |
| 可编程接口 | `mapper.py`, `reducer.py` |
| wordcount | `wordcount_mapper.py`, `wordcount_reducer.py` |
| 性能指标量化 | `benchmark.py`, 8 项指标 |
| 运行过程可视化 | `/dashboard` 页面 |
| 演示叙事包装 | 多规模输入文件 + 重复词数据 |