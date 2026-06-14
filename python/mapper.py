"""
mapper.py

这是原项目已有的 map 接口文件，分布式版本继续复用它。

用户如果想写新的 MapReduce 程序，只需要：
1. 新建一个 mapper 文件；
2. 定义一个类继承 Mapper；
3. 实现 map(self, line) 方法；
4. 返回 [(key, value), ...]。

例如 wordcount_mapper.py 就是一个例子。
"""

from abc import ABCMeta, abstractmethod
from typing import Any, List, Tuple


class Mapper(metaclass=ABCMeta):
    @abstractmethod
    def map(self, line: str) -> List[Tuple[Any, Any]]:
        """处理一行输入，返回多个 key/value pair。"""
        pass
