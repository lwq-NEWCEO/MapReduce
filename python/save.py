"""
save.py

这个文件是原项目已有的小工具，分布式版本继续复用它。

作用：
把 WordCountMapper / WordCountReducer 这两个“类”保存成 pickle 文件。

为什么要保存成 pickle？
- client 提交任务时，只传 mapper.pkl 和 reducer.pkl 路径；
- worker 执行任务时，从 pickle 文件加载用户自定义的 mapper/reducer 类；
- 这样框架本身不用写死 wordcount 逻辑，满足“提供可编程 map/reduce 接口”的要求。
"""

import pickle

from wordcount_mapper import WordCountMapper
from wordcount_reducer import WordCountReducer


if __name__ == '__main__':
    with open('./mapper.pkl', 'wb') as f:
        pickle.dump(WordCountMapper, file=f)

    with open('./reducer.pkl', 'wb') as f:
        pickle.dump(WordCountReducer, file=f)

    with open('./combiner.pkl', 'wb') as f:
        pickle.dump(WordCountReducer, file=f)
