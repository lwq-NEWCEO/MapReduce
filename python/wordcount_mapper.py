"""
wordcount_mapper.py

wordcount 的 map 函数。

输入：
"a bb cc"

输出：
[("a", 1), ("bb", 1), ("cc", 1)]

分布式版本中：
- worker 执行 run_map_task()
- run_map_task() 会逐行调用 WordCountMapper.map(line)
"""

from typing import List, Tuple

from mapper import Mapper


class WordCountMapper(Mapper):
    def map(self, line: str) -> List[Tuple[str, int]]:
        # 按空格切词。
        words = line.split(" ")

        # 每个单词输出一次 (word, 1)。
        return [(word, 1) for word in words if word]
