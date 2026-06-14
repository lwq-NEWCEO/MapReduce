"""
wordcount_reducer.py

wordcount 的 reduce 函数。

输入例子：
key = "a"
values = [1, 1, 1]

输出：
("a", 3)

分布式版本中：
- worker 的 run_reduce_task() 会把同一个 key 的所有 value 聚合到一个列表；
- 然后调用 WordCountReducer.reduce(key, values)。
"""

from typing import List

from reducer import Reducer


class WordCountReducer(Reducer):
    def reduce(self, key: str, values: List[int]) -> tuple[str, int]:
        # wordcount 的 reduce 就是把所有 1 相加。
        return (key, sum(values))
