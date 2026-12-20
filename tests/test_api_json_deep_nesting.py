"""写入口对「深层嵌套 JSON」必须在所有支持的 Python 版本上都不 5xx（CI 的 py3.11 job 实测 33 个写入口 × 500）。

现象：body 为 b'[' * 3000 时，Python 3.11 的 json 解析抛 RecursionError（3.12+ 抛 ValueError，被 Flask 的
silent=True 吞成 None）；`request.get_json(silent=True)` 只吞 ValueError → RecursionError 冒到 Flask → 500。
一个十几 KB 的请求就能让每个写入口报 500，还会在日志里刷 traceback。
修法：所有读请求体的地方走 `_json_silent()`（额外吞 RecursionError），再由 `_json_object()` 把「不是 JSON 对象」归一成 400。
"""
import sys

import pytest

api = pytest.importorskip("finhack.server.default.api")


def _app():
    from flask import Flask
    app = Flask("ft_json_deep")
    app.register_blueprint(api.api_bp)
    app.config["TESTING"] = True
    return app


DEEP_UNTERMINATED = b"[" * 3000                       # webui 入口扫描用的那条
DEEP_VALID = b"[" * 2000 + b"]" * 2000                # 合法 JSON，但不是对象
NESTED_OBJECT = b'{"a":' * 800 + b"1" + b"}" * 800    # 合法 JSON 对象，嵌套深但在各版本 json 的递归上限内


def test_json_silent_helpers_never_raise_on_deep_nesting():
    """解析不了（3.11 的 RecursionError / 3.13 的 ValueError）→ None → {}；解析出非对象 → abort(400)。两条路都不 5xx。"""
    from werkzeug.exceptions import HTTPException
    app = _app()
    for raw in (DEEP_UNTERMINATED, DEEP_VALID):
        with app.test_request_context("/x", method="POST", data=raw, content_type="application/json"):
            v = api._json_silent()
        assert v is None or isinstance(v, (list, dict)), v
        with app.test_request_context("/x", method="POST", data=raw, content_type="application/json"):
            if v is None:
                assert api._json_object() == {}
            else:
                with pytest.raises(HTTPException) as ei:      # 合法 JSON 但不是对象 → abort(400)
                    api._json_object()
                assert ei.value.response is not None and ei.value.response.status_code == 400, ei.value.response


@pytest.mark.parametrize("raw", [DEEP_UNTERMINATED, DEEP_VALID, b"{bad json", b"\xff\xfe\x00"])
def test_write_route_answers_4xx_not_5xx_on_any_python_version(raw):
    app = _app()
    with app.test_client() as c:
        r = c.post("/api/run/backtest", data=raw, content_type="application/json")
    assert r.status_code < 500, (sys.version.split()[0], r.status_code, r.data[:200])
    assert r.status_code == 400, (sys.version.split()[0], r.status_code)


def test_deep_but_valid_object_is_still_parsed():
    app = _app()
    with app.test_request_context("/x", method="POST", data=NESTED_OBJECT, content_type="application/json"):
        d = api._json_object()
    assert isinstance(d, dict) and d                      # 解析得到对象（各版本 json 的递归上限内）
