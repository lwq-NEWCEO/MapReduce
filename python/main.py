"""
main.py

这是原始单机集中式 MapReduce 主程序。

本次基础任务没有删除它，而是保留作对照：
- 单机版：main.py 一次性读取输入、map、shuffle、reduce、输出；
- 分布式版：master.py + worker.py + client.py 分阶段协作完成同样的事。

你后续写报告时可以说：
“我保留了原单机实现，并在其 map / shuffle / reduce 思路上扩展了 master-worker 服务化架构。”
"""

import os
import pickle
import sys
from typing import Any, Dict, List, Tuple

from mapper import Mapper
from reducer import Reducer


if __name__ == '__main__':
    input_path = sys.argv[1]
    output_path = sys.argv[2]
    mapper_path = sys.argv[3]
    reducer_path = sys.argv[4]

    # 加载用户自定义 mapper。
    mapper: Mapper
    with open(mapper_path, 'rb') as f:
        mapper = pickle.load(f)()

    # 加载用户自定义 reducer。
    reducer: Reducer
    with open(reducer_path, 'rb') as f:
        reducer = pickle.load(f)()

    # input：一次性读取所有输入行。
    lines = []
    with open(input_path, 'r') as f:
        for line in f:
            lines.append(line.rstrip(os.linesep))

    # map：每一行调用 mapper.map。
    pairs: List[Tuple[Any, Any]] = []
    for line in lines:
        pairs.extend(mapper.map(line))

    # shuffle：把相同 key 的 value 放到同一个 list。
    intermediate: Dict[Any, list] = {}
    for pair in pairs:
        values = intermediate.get(pair[0])
        if values is None:
            intermediate[pair[0]] = [pair[1]]
        else:
            values.append(pair[1])

    intermediate_list: List[Tuple[Any, list]] = list(intermediate.items())
    intermediate_list.sort(key=lambda x: str(x[0]))

    # reduce：每个 key 调用一次 reducer.reduce。
    result: List[Tuple[Any, Any]] = []
    for pair in intermediate_list:
        result.append(reducer.reduce(pair[0], pair[1]))

    # output：写出最终结果。
    with open(output_path, 'w') as f:
        for pair in result:
            f.write(str(pair[0]))
            f.write('\t')
            f.write(str(pair[1]))
            f.write(os.linesep)
