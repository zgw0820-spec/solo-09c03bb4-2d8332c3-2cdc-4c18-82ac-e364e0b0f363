"""上联故障演示平台：gNMI ON_CHANGE 订阅 + 断流/重连状态管理。"""
import os as _os
import sys as _sys

# grpc_tools 生成的 stub 使用绝对导入（from gnmi import gnmi_pb2），
# 这里把 app/ 与 app/gen 加入 sys.path，保证容器内和本地两种启动方式都能导入。
_HERE = _os.path.dirname(_os.path.abspath(__file__))
for _p in (_HERE, _os.path.join(_HERE, "gen")):
    if _p not in _sys.path:
        _sys.path.insert(0, _p)
