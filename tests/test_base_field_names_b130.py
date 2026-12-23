# -*- coding: utf-8 -*-
"""基础字段名的认定要与 factor init 实际入库的字段一致（B130，2026-12-24）。

修之前：indicatorEngine._BASE_FIELD_RE 只认 open / high / low / close / volume / amount / vwap / returns / adj_factor /
pe / pb / ps / total_mv / circ_mv / turnover（可带数字后缀）。factor init（finhack/factor/default/baseFields.py）入库的
后复权副套 open_hfq / high_hfq / low_hfq / close_hfq / vwap_hfq 不在其中——这些名字出现在指标清单里时，
「找指标信息」探测失败后会记一条 ERROR「无法获取指标信息: close_hfq」（实际是预期内的「不是指标，是基础字段」）。
同一类上还有两份 BASE_FIELD_NAMES（161 行的空 frozenset 被 816 行的元组覆盖，前者是死代码），_isBaseGroup 只认元组。

修之后：_BASE_FIELD_RE 认 FIELDS + HFQ_FIELDS（带数字后缀）；_isBaseGroup 改为用同一个判断；死掉的空 frozenset 删掉。
pe_ttm / dv_ratio / turnover_rate 这类 tushare daily_basic 的列名**不是**基础字段（factor init 不入库它们，它们经
indicators/<市场>/x1d/mix_*.py 从库里对齐）——写进清单仍然要报 ERROR，本文件有用例钉住这一点。"""
from finhack.factor.default import indicatorEngine as E
from finhack.factor.default.baseFields import FIELDS, HFQ_FIELDS


def _ok(n):
    return E.indicatorEngine._looks_like_base_field(n)


class TestHfqBaseFields:
    def test_every_factor_init_field_is_recognised(self):
        for n in FIELDS + HFQ_FIELDS:
            assert _ok(n), n

    def test_hfq_with_parameter_suffix(self):
        for n in ('close_hfq_0', 'close_hfq', 'open_hfq_5_0', 'vwap_hfq_3_0'):
            assert _ok(n), n

    def test_nonexistent_hfq_variants_are_not_base_fields(self):
        # volume / amount / returns 没有 *_hfq 副套；认下来只会把「写了不存在的字段」从 ERROR 变成静默跳过
        for n in ('volume_hfq', 'amount_hfq', 'returns_hfq', 'close_hfq_ratio_0', 'hfq_close'):
            assert not _ok(n), n


class TestDailyBasicColumnsAreNotBaseFields:
    def test_pe_ttm_and_friends_stay_errors(self):
        for n in ('pe_ttm', 'pe_ttm_0', 'dv_ratio', 'dv_ratio_0', 'turnover_rate', 'turnover_rate_0', 'ps_ttm_0'):
            assert not _ok(n), n


class TestBaseGroup:
    def test_hfq_group_counts_as_base_group(self):
        assert E.indicatorEngine._isBaseGroup(['close_hfq_0', 'open_hfq_0', 'vwap_hfq_0'])

    def test_previous_semantics_unchanged(self):
        assert E.indicatorEngine._isBaseGroup(['close_0', 'high_0'])
        assert not E.indicatorEngine._isBaseGroup(['close_0', 'MACD_0'])
        assert not E.indicatorEngine._isBaseGroup([])

    def test_base_group_uses_the_same_recogniser(self):
        """守卫：_isBaseGroup 的名单不能再与 _looks_like_base_field 各说各话（原来两份 BASE_FIELD_NAMES）。"""
        for n in E.indicatorEngine.BASE_FIELD_NAMES:
            assert _ok(n), n


class TestNoErrorLogged:
    def test_hfq_probe_is_debug_not_error(self, monkeypatch):
        import finhack.library.log as Log
        errors = []
        monkeypatch.setattr(Log.logger, 'error', lambda *a, **k: errors.append(a[0] if a else k))
        monkeypatch.setattr(E.indicatorEngine, 'getIndicatorInfo', staticmethod(lambda *a, **k: (False, False, False, [], [])))
        monkeypatch.setattr(E.indicatorEngine, '_getIndicatorListPath', lambda *a, **k: None, raising=False)
        try:
            E.indicatorEngine.computeIndicator('cn_stock', '1d', ['close_hfq_0'], process_num=1, start_date='20240101',
                                               end_date='20240102', code_list=['A'], save=False)
        except Exception:
            pass
        assert not [e for e in errors if '无法获取指标信息' in str(e)], errors
        # 对照：不是基础字段的名字仍要报 ERROR（这条行为不能被顺手改掉）
        errors.clear()
        try:
            E.indicatorEngine.computeIndicator('cn_stock', '1d', ['pe_ttm_0'], process_num=1, start_date='20240101',
                                               end_date='20240102', code_list=['A'], save=False)
        except Exception:
            pass
        assert [e for e in errors if '无法获取指标信息' in str(e)], errors
