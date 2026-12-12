# -*- coding: utf-8 -*-
"""依赖升级的冒烟级回归（2026-12-12，走查 D1「两步升级」）。

锁文件里一批有已知漏洞的包被定向升级（certifi / urllib3 / requests / idna / werkzeug / flask / anyio / h11 / httpcore /
fsspec / lxml / pyarrow / fonttools / pillow / soupsieve / filelock）。这里不比较版本号，只验证 finhack 真正用到的那几个接口
在升级后还能用——都是零网络、几十毫秒的小用例：

  - filelock：finhack/factor/default/taskRunner.py 用 `from filelock import FileLock` 给任务加锁；
  - Pillow：matplotlib 出图 / quantstats 报告的图像编解码；
  - beautifulsoup4 + soupsieve：tushare 解析网页；
  - 出网 HTTP 栈：导入 + 用 certifi 的根证书建一个 SSL 上下文；
  - pyarrow：因子 / 行情 parquet 的读写往返；
  - lxml：解析一段 HTML。
"""
import ssl

import pandas as pd


def test_filelock_api_used_by_task_runner(tmp_path):
    from filelock import FileLock
    lock = FileLock(str(tmp_path / 'task.lock'))
    with lock:
        assert lock.is_locked
    assert not lock.is_locked
    lock.acquire()
    try:
        assert lock.is_locked
    finally:
        lock.release()


def test_pillow_round_trip(tmp_path):
    from PIL import Image
    p = tmp_path / 'x.png'
    Image.new('RGB', (4, 3), (200, 10, 10)).save(p)
    with Image.open(p) as im:
        assert im.size == (4, 3)


def test_matplotlib_can_render_to_png(tmp_path):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(2, 1))
    ax.plot([0, 1, 2], [0, 1, 0])
    fig.savefig(tmp_path / 'a.png', dpi=20)
    plt.close(fig)
    assert (tmp_path / 'a.png').stat().st_size > 100


def test_bs4_soupsieve_select():
    from bs4 import BeautifulSoup
    soup = BeautifulSoup('<html><body><a href="/x">1</a><a>2</a><p class="k">t</p></body></html>', 'html.parser')
    assert [a.get('href') for a in soup.select('a[href]')] == ['/x']
    assert soup.select_one('p.k').text == 't'


def test_http_stack_imports_and_certifi_bundle_loads():
    import importlib.metadata as md
    import anyio  # noqa: F401
    import certifi
    import h11  # noqa: F401
    import httpcore  # noqa: F401
    import httpx  # noqa: F401
    import idna  # noqa: F401
    import requests  # noqa: F401
    import urllib3  # noqa: F401
    import werkzeug  # noqa: F401
    import flask  # noqa: F401
    for dist in ('anyio', 'certifi', 'h11', 'httpcore', 'httpx', 'idna', 'requests', 'urllib3', 'werkzeug', 'flask'):
        assert md.version(dist)
    ctx = ssl.create_default_context(cafile=certifi.where())     # 出网 HTTPS 的信任根能被 openssl 加载
    assert ctx.get_ca_certs()


def test_pyarrow_parquet_round_trip(tmp_path):
    import pyarrow
    import pyarrow.parquet as pq
    df = pd.DataFrame({'time': pd.date_range('2024-01-01', periods=5), 'code': ['A'] * 5, 'close': [1.0, 2, 3, 4, 5]})
    p = tmp_path / 'k.parquet'
    df.to_parquet(p, engine='pyarrow', index=False)
    back = pq.read_table(p).to_pandas()
    assert list(back.columns) == ['time', 'code', 'close'] and back['close'].tolist() == [1.0, 2, 3, 4, 5]
    assert pyarrow.__version__


def test_lxml_parses_html():
    from lxml import html as lhtml
    doc = lhtml.fromstring('<html><body><table><tr><td>7</td></tr></table></body></html>')
    assert doc.xpath('//td/text()') == ['7']
