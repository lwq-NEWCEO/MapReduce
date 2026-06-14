"""
mr_common.py

这个文件是本次新增的“公共工具文件”。

为什么要加它？
- master、worker、client 都需要发送/接收 HTTP JSON。
- 如果每个文件都重复写 urllib、json、路径处理，代码会乱。
- 所以把通用逻辑集中放在这里。

后续继续修改时：
- 如果你要增加新的 HTTP API，通常可以继续复用 read_json_body、write_json、http_json。
- 如果你以后把 HTTP 换成 RPC、gRPC，也可以从这个文件开始替换。
"""

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional


def ensure_dir(path: str) -> None:
    """确保目录存在。

    os.makedirs(..., exist_ok=True) 的意思是：
    - 如果目录不存在，就创建；
    - 如果目录已存在，不报错。
    """
    os.makedirs(path, exist_ok=True)


def abs_path(path: str) -> str:
    """把用户传入的路径统一转成绝对路径。

    这样 master / worker 在处理文件时不容易因为当前工作目录不同而找不到文件。
    """
    return os.path.abspath(os.path.expanduser(path))


def read_json_body(handler) -> Dict[str, Any]:
    """从 HTTP 请求体中读取 JSON 数据。

    用在 master 的 POST 接口中，例如：
    - POST /jobs
    - POST /task_done
    - POST /task_failed
    """
    length = int(handler.headers.get('Content-Length', 0))
    if length <= 0:
        return {}

    raw = handler.rfile.read(length).decode('utf-8')
    if not raw:
        return {}

    return json.loads(raw)


def write_json(handler, status_code: int, payload: Dict[str, Any]) -> None:
    """向 HTTP 客户端返回 JSON 响应。

    master 和 worker 的 health 接口都会用到。
    """
    body = json.dumps(payload, ensure_ascii=False, indent=2).encode('utf-8')

    handler.send_response(status_code)
    handler.send_header('Content-Type', 'application/json; charset=utf-8')
    handler.send_header('Content-Length', str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def http_json(
    method: str,
    url: str,
    payload: Optional[Dict[str, Any]] = None,
    timeout: int = 10,
) -> Dict[str, Any]:
    """发送 HTTP JSON 请求，并把响应解析成 dict。

    client 提交任务、worker 拉取任务、worker 汇报任务完成，都会调用它。

    参数说明：
    - method: 'GET' 或 'POST'
    - url: 目标地址
    - payload: POST 时发送的 JSON 内容；GET 时一般为 None
    - timeout: 请求超时时间
    """
    data = None
    headers = {'Accept': 'application/json'}

    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        headers['Content-Type'] = 'application/json; charset=utf-8'

    request = urllib.request.Request(
        url,
        data=data,
        headers=headers,
        method=method.upper(),
    )

    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode('utf-8')
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        # 如果服务器返回 4xx / 5xx，这里把错误内容解析出来，方便排查。
        raw = exc.read().decode('utf-8')
        try:
            detail = json.loads(raw)
        except json.JSONDecodeError:
            detail = {'error': raw}
        raise RuntimeError(f'HTTP {exc.code} from {url}: {detail}') from exc


def make_url(base_url: str, path: str, query: Optional[Dict[str, str]] = None) -> str:
    """拼接 URL。

    例子：
    make_url('http://127.0.0.1:8000', '/task', {'worker_id': 'worker-1'})
    得到：
    http://127.0.0.1:8000/task?worker_id=worker-1
    """
    base = base_url.rstrip('/')
    if query:
        return f"{base}{path}?{urllib.parse.urlencode(query)}"
    return f"{base}{path}"
