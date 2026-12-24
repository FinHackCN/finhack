# -*- coding: utf-8 -*-
"""finhack check 的报告必须真能写出来（M3-15，2026-12-24）。

背景（生产实证）：全面测试第二轮（12-20）给 HTML 报告做「动态插值统一转义」时，把一段 .format 模板里的
{health} / {msg} 机械地换成了 {self._e(health)} / {self._e(msg)}——.format 把它当成名为 self 的占位符，
KeyError: 'self'，整份 HTML 生成失败。_save_reports 三份文本都在内存里生成完才落盘，所以 json / md 也一起没写；
它只打印一句「保存报告失败」、退出码 0。12-21 合入 main 之后生产上 finhack check 再没存下过报告，
dashboard 的「数据体检」一直显示 12-20 07:51 的那份，刷新任务却显示成功。
只要有任何一个市场的时间序列目录就会走到那段模板——测试夹具里一直只有代码序列目录，所以没抓到。

修：①那段改回 f-string（转义保留）；②_save_reports 返回成败，_run 写不出报告就抛 UserFacingError（退出码 4）。
全部在临时目录里做。"""
import json
from types import SimpleNamespace

import pytest


def _mk(tmp_path, monkeypatch):
    from finhack.check.default import default_check as DC
    base = tmp_path / 'proj'
    data = base / 'data'
    kline = data / 'market' / 'kline'
    kline.mkdir(parents=True)
    (data / 'reports').mkdir(parents=True)
    cp_dir = data / 'cache' / 'checkpoint'
    cp_dir.mkdir(parents=True)
    for name, val in (('BASE_DIR', str(base)), ('DATA_DIR', str(data)), ('KLINE_DIR', str(kline)),
                      ('CACHE_DIR', str(data / 'cache')), ('FACTORS_DIR', str(data / 'factors')),
                      ('REPORTS_DIR', str(data / 'reports')), ('CHECKPOINT_DIR', str(cp_dir)),
                      ('FACTORS_CACHE_DIR', str(data / 'cache' / 'factors')),
                      ('KLINE_CACHE_DIR', str(data / 'cache' / 'kline'))):
        monkeypatch.setattr(DC, name, val, raising=False)
    return DC, base, kline


def _csv(p, rows=2):
    p.parent.mkdir(parents=True, exist_ok=True)
    lines = ['time,code,open,high,low,close,volume,amount']
    for i in range(rows):
        lines.append(f'2024-01-0{i % 9 + 1},600000.SH,10,10.5,9.8,10.2,1000,10200')
    p.write_text('\n'.join(lines) + '\n', encoding='utf-8')


class TestReportIsReallySaved:
    def test_html_renders_when_a_market_has_timebased_files(self, tmp_path, monkeypatch):
        """有时间序列目录 → HTML 里要出「年份分布 + 健康度」那段；修前 KeyError: 'self'，三份报告一份都没有。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        for d in ('02', '03'):
            _csv(kline / 'timebased' / 'cn_stock' / '1d' / '2024' / '01' / d / 'cn_stock_kline_merged.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_file_data()
        assert chk._save_reports() is True, '修前：返回 None，且 reports 目录里什么都没写'
        rep = base / 'data' / 'reports'
        for f in ('check_report.json', 'check_report.md', 'check_report.html'):
            assert (rep / f).stat().st_size > 0, f
        html = (rep / 'check_report.html').read_text(encoding='utf-8')
        assert '年份分布' in html and 'health-bar' in html and 'year-cell year-complete' in html
        assert json.loads((rep / 'check_report.json').read_text(encoding='utf-8'))['health_score'] == chk.report['health_score']

    def test_run_fails_loudly_when_report_cannot_be_written(self, tmp_path, monkeypatch):
        """写不出报告：run() 必须抛 UserFacingError（退出码 4），不能「检查完成」退出码 0。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        from finhack.library.user_error import UserFacingError

        def boom(self):
            raise RuntimeError('disk full (simulated)')
        monkeypatch.setattr(DC.DefaultCheck, '_generate_html_report', boom)
        chk = DC.DefaultCheck(SimpleNamespace())
        with pytest.raises(UserFacingError) as ei:
            chk.run()
        assert '没能写出来' in str(ei.value) and ei.value.exit_code == 4
        assert not (base / 'data' / 'reports' / 'check_report.json').exists()
        # 锁已释放：下一次能再跑
        monkeypatch.setattr(DC.DefaultCheck, '_generate_html_report', lambda self: '<html></html>')
        DC.DefaultCheck(SimpleNamespace()).run()
