#!/usr/bin/env bash
# run_distributed.sh
#
# 这个文件是本次新增的一键运行脚本。
#
# 它会自动完成：
# 1. 保存 wordcount mapper/reducer；
# 2. 清理上一次运行结果；
# 3. 启动 master；
# 4. 启动两个 worker；
# 5. 提交 wordcount 作业；
# 6. 等待结果；
# 7. 退出时自动关闭服务。
#
# 适合课堂验收时快速演示基础功能。

set -e

PYTHON=${PYTHON:-python3}

MASTER_HOST=127.0.0.1
MASTER_PORT=8000
MASTER_URL="http://${MASTER_HOST}:${MASTER_PORT}"

# 使用 pickle 保存 wordcount 的 mapper 和 reducer 类。
# 会生成：
# - mapper.pkl
# - reducer.pkl
$PYTHON -S save.py

# 清理上一次运行结果，避免旧文件影响演示。
rm -rf ./mr-tmp ../output_distributed.txt

# 启动 master 服务。
# --task-timeout 10 表示任务超过 10 秒未完成则重新分配
# --max-attempts 3 表示每个任务最多重试 3 次
$PYTHON -S master.py --host "$MASTER_HOST" --port "$MASTER_PORT" --base-dir . --task-timeout 10 --max-attempts 3 > master.log 2>&1 &
MASTER_PID=$!

# 给 master 一点启动时间。
sleep 1

# 启动两个 worker。
# 这里开两个 worker 是为了体现“分布式/多 worker”执行方式。
$PYTHON -S worker.py --master "$MASTER_URL" --worker-id worker-1 --port 9001 > worker-1.log 2>&1 &
WORKER1_PID=$!

$PYTHON -S worker.py --master "$MASTER_URL" --worker-id worker-2 --port 9002 > worker-2.log 2>&1 &
WORKER2_PID=$!

cleanup() {
  # 退出脚本时关闭 master 和 worker，避免端口被占用。
  $PYTHON -S client.py --master "$MASTER_URL" shutdown >/dev/null 2>&1 || true
  kill "$WORKER1_PID" "$WORKER2_PID" "$MASTER_PID" >/dev/null 2>&1 || true
  wait "$WORKER1_PID" "$WORKER2_PID" "$MASTER_PID" >/dev/null 2>&1 || true
}

trap cleanup EXIT

# 提交 wordcount 作业并等待完成。
# --enable-combine 启用 map 端本地聚合
# --combiner 指定 combiner 文件（wordcount 复用 reducer 作为 combiner）
# --compress-shuffle 启用中间文件 gzip 压缩
$PYTHON -S client.py --master "$MASTER_URL" submit \
  --input ../input.txt \
  --output ../output_distributed.txt \
  --mapper ./mapper.pkl \
  --reducer ./reducer.pkl \
  --num-mappers 3 \
  --num-reducers 2 \
  --enable-combine \
  --combiner ./combiner.pkl \
  --compress-shuffle \
  --wait

echo
echo "--- output_distributed.txt ---"
cat ../output_distributed.txt
