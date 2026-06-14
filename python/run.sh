#!/usr/bin/env bash
# run.sh
#
# 这是原始“单机集中式”wordcount 的运行脚本。
# 我把它保留下来，是为了方便你做对照：
#
# - run.sh：单机版本，只运行 main.py；
# - run_distributed.sh：分布式版本，运行 master + worker + client。
#
# 验收时你可以先展示 run.sh 的单机结果，
# 再展示 run_distributed.sh 的分布式结果，说明你是在原框架上扩展的。

set -e

PYTHON=${PYTHON:-python3}

# 使用 pickle 保存 wordcount 的 mapper 和 reducer。
$PYTHON -S save.py

# 运行单机版 wordcount。
$PYTHON -S main.py ../input.txt ../output.txt ./mapper.pkl ./reducer.pkl
