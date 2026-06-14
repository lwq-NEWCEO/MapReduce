"""
reducer.py

这是原项目已有的 reduce 接口文件，分布式版本继续复用它。

用户如果想写新的 MapReduce 程序，只需要：
1. 新建一个 reducer 文件；
2. 定义一个类继承 Reducer；
3. 实现 reduce(self, key, values) 方法；
4. 返回一个最终的 (key, result)。
"""

from abc import ABCMeta, abstractmethod
from typing import Any


class Reducer(metaclass=ABCMeta):
    @abstractmethod
    def reduce(self, key: Any, values: list) -> tuple[Any, Any]:
        """处理某个 key 的所有 value，返回聚合结果。"""
        pass
