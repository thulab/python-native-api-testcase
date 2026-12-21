"""PLM 执行适配：用平台注入的 K8s 实例地址覆盖 conf/config.yml。

测试代码统一通过 ``yaml.safe_load`` 读取 ``../conf/config.yml``；这里在 pytest
加载测试模块前包一层，避免逐个修改测试文件。PLM 执行（存在
``PLM_AUTOMATION_TYPE``）时缺少 IOTDB_HOST/IOTDB_PORT 直接失败，不回落
到 127.0.0.1。本地手工运行不设置这些环境变量时行为不变。
"""

import inspect
import os
import re
import sys

import yaml

_original_safe_load = yaml.safe_load
_printed_endpoint = False

# apache-iotdb 2.0.11 PyPI 发布包的部分查询方法用位置参数构造 SessionDataSet 时，
# 把 session_id 和 statement_id 传反了（源码快照用关键字参数，没有这个问题）。
# TimechoDB 2.0.13.x 的 fetchResultsV2 会校验 (statement_id, query_id) 属于当前
# 会话，两个 id 不一致时多页查询返回 803 "The requested query does not belong
# to the current session."。这里在进程内把已构造结果集的内部 id 校正回 Session
# 自己的值；只包裹检测到缺陷的方法，正常客户端/execute_last_data_query 不受影响。
_BROKEN_CLIENT_METHODS = (
    "execute_query_statement",
    "execute_statement",
    "execute_raw_data_query",
)


def _patch_iotdb_client_session_ids() -> None:
    try:
        from iotdb.Session import Session
    except ImportError:
        return

    broken = []
    for name in _BROKEN_CLIENT_METHODS:
        method = getattr(Session, name, None)
        if method is None or getattr(method, "__plm_session_id_fixed__", False):
            continue
        try:
            source = inspect.getsource(method)
        except (OSError, TypeError):
            continue
        compact = re.sub(r"\s+", "", source)
        # 缺陷顺序：query_id, session_id, client, statement_id
        if "self.__session_id,self.__client,self.__statement_id," in compact:
            broken.append(name)

    for name in broken:
        original = getattr(Session, name)

        def wrapper(self, *args, __original=original, **kwargs):
            dataset = __original(self, *args, **kwargs)
            try:
                rpc_dataset = dataset.iotdb_rpc_data_set
                rpc_dataset._IoTDBRpcDataSet__session_id = self._Session__session_id
                rpc_dataset._IoTDBRpcDataSet__statement_id = self._Session__statement_id
            except AttributeError:
                pass
            return dataset

        wrapper.__name__ = original.__name__
        wrapper.__doc__ = original.__doc__
        wrapper.__plm_session_id_fixed__ = True
        setattr(Session, name, wrapper)

    if broken:
        print(
            "[plm] 检测到 apache-iotdb 发布包 session/statement id 参数顺序缺陷"
            f"（{', '.join(broken)}），已在进程内修正",
            file=sys.stderr,
            flush=True,
        )


_patch_iotdb_client_session_ids()


def _env(name):
    value = os.environ.get(name)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _apply_plm_overrides(config):
    global _printed_endpoint

    plm_type = _env("PLM_AUTOMATION_TYPE")
    host = _env("IOTDB_HOST")
    port = _env("IOTDB_PORT")
    if plm_type is not None and (host is None or port is None):
        raise RuntimeError(
            "PLM 执行必须提供 K8s 实例连接地址 IOTDB_HOST/IOTDB_PORT"
            f"（当前 host={host or '<未设置>'}, port={port or '<未设置>'}），"
            "不会使用 conf/config.yml 的默认地址"
        )

    if host is not None or port is not None:
        effective_host = host or config.get("host")
        effective_port = port or config.get("port")
        if effective_host and effective_port:
            config["host"] = effective_host
            config["port"] = str(effective_port)
            config["node_urls"] = [f"{effective_host}:{effective_port}"]
            if _env("IOTDB_IS_CLUSTER") is not None:
                config["enable_cluster"] = _env("IOTDB_IS_CLUSTER").lower() == "true"
            else:
                config["enable_cluster"] = False
            if plm_type is not None and not _printed_endpoint:
                print(
                    f"[plm] 使用 K8s 实例地址 {effective_host}:{effective_port}",
                    file=sys.stderr,
                    flush=True,
                )
                _printed_endpoint = True

    user = _env("IOTDB_USER")
    password = _env("IOTDB_PASSWORD")
    if user is not None:
        config["username"] = user
    if password is not None:
        config["password"] = password
    return config


def _safe_load(stream):
    data = _original_safe_load(stream)
    if isinstance(data, dict) and ("host" in data or "node_urls" in data):
        data = _apply_plm_overrides(data)
    return data


yaml.safe_load = _safe_load
