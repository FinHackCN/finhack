# -*- coding: utf-8 -*-
"""B131（2026-12-15）：公式清单「已是最新、这次没算」不是失败。

原来：B59 的「已不旧于依赖字段，跳过计算」让 computeAlpha 落到 status=empty（所有区间均无有效结果），
B16 的 summarize_alpha 把 status != ok 全算失败——输入没有变化的那天（周末 / 节假日 / 当天第二次运行）
`finhack factor run task_list=<公式清单>` 报「成功 0、失败 N … 全部失败：检查基础字段是否已入库」并退出码 3。
生产 12-13 / 12-14 两晚的 alpha 阶段 292 条里 260 条就是这样被记成 empty 的（数据本身没有缺口）。

守三件事：
  1. computeAlpha：所有区间都是「已是最新」→ status=skipped；只要有一个区间真的去算了（哪怕没算出结果）→ 不是 skipped；
  2. summarize_alpha：skipped 不算失败；全是 skipped → 退出码 0 + 一句说明；skipped + 失败（没有成功）→ 仍 0；
     真失败（empty / error / 没见过的 status）全失败 → 仍是退出码 3；
  3. FINHACK_FACTOR_FORCE=1 时不跳过（真的去算）。
零网络、不依赖外部服务；库目录用 tmp_path。
"""
import pandas as pd
import pytest


def _write_pkl(path, last_day):
    s = pd.Series([1.0, 2.0], index=pd.to_datetime(['2023-12-28', last_day]))
    s.to_pickle(str(path))


def _item(name):
    return {'name': name, 'formula': '($close - 5)'}


def _compute(name='a_001', start='20230101', end='20231231'):
    from finhack.factor.default import alphaEngine as A
    return A.alphaEngine.computeAlpha(_item(name), market='cn_stock', freq='1d',
                                      start_date=start, end_date=end, code_list=['000001.SZ'])


@pytest.fixture
def lib(tmp_path, monkeypatch):
    """临时因子库：DATA_DIR 指到 tmp_path，强制重算开关关着。"""
    from finhack.factor.default import factorManager as FM
    monkeypatch.setattr(FM, 'DATA_DIR', str(tmp_path))
    monkeypatch.setenv('FINHACK_FACTOR_FORCE', '')
    return tmp_path


def _stock_dir(root, year):
    d = root / 'factors' / 'matrix' / 'cn_stock' / '1d' / str(year) / '000001.SZ'
    d.mkdir(parents=True, exist_ok=True)
    return d


class TestSummarize:
    def test_all_skipped_is_not_failure(self, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': f'a_{i:03d}', 'status': 'skipped', 'result': pd.DataFrame()} for i in range(5)]
        code, bad = summarize_alpha(res, [r['name'] for r in res])
        assert code == 0 and bad == []
        err = capsys.readouterr().err
        assert '都已是最新' in err and 'FINHACK_FACTOR_FORCE=1' in err
        assert '全部失败' not in err and '退出码 3' not in err and '失败 0' not in err

    def test_skipped_plus_failures_without_ok_is_still_zero(self, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_001', 'status': 'skipped', 'result': pd.DataFrame()},
               {'name': 'a_007', 'status': 'error', 'error': "NameError: name 'cap' is not defined"}]
        code, bad = summarize_alpha(res, ['a_001', 'a_007'])
        assert code == 0 and [b[0] for b in bad] == ['a_007']
        err = capsys.readouterr().err
        assert '成功 0、已是最新跳过 1、失败 1' in err and '全部失败' not in err

    def test_ok_skipped_failed_mix(self, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_001', 'status': 'ok', 'result': pd.DataFrame()},
               {'name': 'a_002', 'status': 'skipped', 'result': pd.DataFrame()},
               {'name': 'a_003', 'status': 'empty', 'error': 'TypeError: cannot convert the series to <class \'int\'>'}]
        code, bad = summarize_alpha(res, ['a_001', 'a_002', 'a_003'])
        assert code == 0 and [b[0] for b in bad] == ['a_003']
        assert '成功 1、已是最新跳过 1、失败 1' in capsys.readouterr().err

    def test_no_skipped_keeps_old_wording(self, capsys):
        """没有 skipped 时文案与 B16 一致（别的测试 / 脚本按「成功 X、失败 Y」找）。"""
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_001', 'status': 'ok', 'result': pd.DataFrame()},
               {'name': 'a_007', 'status': 'error', 'error': "NameError: name 'cap' is not defined"}]
        code, bad = summarize_alpha(res, ['a_001', 'a_007'])
        assert code == 0 and len(bad) == 1
        assert '成功 1、失败 1' in capsys.readouterr().err

    @pytest.mark.parametrize('st', ['empty', 'error', 'weird'])
    def test_real_failures_alone_still_exit_three(self, capsys, st):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_007', 'status': st, 'error': "NameError: name 'cap' is not defined"},
               {'name': 'a_008', 'status': st, 'error': 'SyntaxError: invalid syntax'}]
        code, bad = summarize_alpha(res, ['a_007', 'a_008'])
        assert code == 3 and len(bad) == 2
        err = capsys.readouterr().err
        assert '全部失败' in err and '退出码 3' in err and '已是最新' not in err


class TestComputeAlpha:
    def test_all_ranges_up_to_date_returns_skipped(self, lib, monkeypatch):
        from finhack.factor.default import alphaEngine as A, factorManager as FM
        d = _stock_dir(lib, 2023)
        _write_pkl(d / 'close.pkl', '2023-12-29')      # 输入
        _write_pkl(d / 'a_001.pkl', '2023-12-29')      # 产出不旧于输入

        def boom(*a, **k):
            raise AssertionError('已是最新时不应去加载数据 / 计算')
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto', staticmethod(boom))
        monkeypatch.setattr(A.alphaEngine, '_process_alpha_df', staticmethod(boom))
        r = _compute()
        assert r['status'] == 'skipped' and r['result'].empty and 'error' not in r

    def test_input_newer_than_output_is_not_skipped(self, lib, monkeypatch):
        """输入比产出新（来了新行情）→ 不能跳过；这里让它真的去算（算不出东西 → empty，带不带原因都行）。"""
        from finhack.factor.default import factorManager as FM
        d = _stock_dir(lib, 2023)
        _write_pkl(d / 'close.pkl', '2023-12-29')
        _write_pkl(d / 'a_001.pkl', '2023-12-28')      # 产出落后一天
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto', staticmethod(lambda *a, **k: iter(())))
        r = _compute()
        assert r['status'] == 'empty'                   # 去算了但没算出结果：不是「已是最新」

    def test_first_range_exists_second_missing_is_not_skipped(self, lib, monkeypatch):
        from finhack.factor.default import factorManager as FM
        d22 = _stock_dir(lib, 2022)
        _write_pkl(d22 / 'a_001.pkl', '2022-12-30')     # 2022 已存在 → 跳过；2023 不存在 → 去算
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto', staticmethod(lambda *a, **k: iter(())))
        r = _compute(start='20220101', end='20231231')
        # 【2026-12-22 净室走查 B20】第二个区间连基础字段都没有 = 无事可做，不再算「空结果」：2022 已是最新 + 2023 无数据 → skipped。
        # 原来落 empty，在 summarize_alpha 里被当失败：重跑已算过的清单（默认窗口到「今天」越过行情末日）退出码 3、提示去 factor init。
        assert r['status'] == 'skipped'

    def test_force_switch_recomputes(self, lib, monkeypatch):
        from finhack.factor.default import alphaEngine as A, factorManager as FM
        d = _stock_dir(lib, 2023)
        _write_pkl(d / 'close.pkl', '2023-12-29')
        _write_pkl(d / 'a_001.pkl', '2023-12-29')
        monkeypatch.setenv('FINHACK_FACTOR_FORCE', '1')
        computed = []

        def fake_process(chunk, prep, name, rs, re, market, freq):
            computed.append(name)
            return None
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto',
                            staticmethod(lambda *a, **k: iter([pd.DataFrame({'close': [1.0]})])))
        monkeypatch.setattr(A.alphaEngine, '_process_alpha_df', staticmethod(fake_process))
        r = _compute()
        assert computed == ['a_001'] and r['status'] == 'empty'

    def test_source_contract(self):
        """两个跳过分支都计数；全跳过才返回 skipped（源码契约，防止以后改回去）。"""
        import inspect
        from finhack.factor.default import alphaEngine as A
        src = inspect.getsource(A.alphaEngine.computeAlpha)
        assert src.count('skipped_ranges += 1') == 2 and src.count('nodata_ranges += 1') == 1
        assert 'skipped_ranges + nodata_ranges == len(time_ranges)' in src      # B20：无数据区间与已最新同样算无事可做
        assert '"status": "skipped"' in src
        assert '"status": "empty", "result": pd.DataFrame(), "error": last_error' in src
