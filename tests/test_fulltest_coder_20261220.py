"""全面测试班（coder，2026-12-20）补的回归测试：深测发现的两个确定性缺陷。

D1  finhack/library/return_alignment.py::to_date_key   —— 文档承诺「认不出返回 None」，但 inf / -inf 抛
    OverflowError、pd.NaT 抛 ValueError；上游 align_daily_returns 本应「拿不到日期就返回 None、由调用方
    退回按位置对齐」，基准日期列里混进一个 NaT 就在回测出报告时直接崩。
D3  finhack/library/parquet_filter.py::time_scalar     —— 数字边界被 pandas 当纳秒纪元（1678752000 → 1970-01-01），
    不报错，静默读空窗口 / 读全量；改成明确的 KlinePushdownError。
"""
import datetime as dt
import math

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from finhack.library.parquet_filter import KlinePushdownError, build_kline_filter, time_scalar
from finhack.library.return_alignment import align_daily_returns, to_date_key


class TestToDateKeyUnparseable:
    @pytest.mark.parametrize("v", [float("inf"), float("-inf"), np.float64("inf"), pd.NaT, np.float64("nan")])
    def test_non_finite_and_nat_return_none(self, v):
        # 认不出 → None；不能抛异常
        assert to_date_key(v) is None

    def test_align_daily_returns_with_nat_in_bench_dates_falls_back_to_none(self):
        # 设计：日期认不出 → 返回 None，调用方退回按位置对齐（不能在这里崩）
        pairs = align_daily_returns(["20240102", "20240103"], [0.1, 0.2], [pd.NaT, "20240103"], [100.0, 101.0])
        assert pairs is None

    def test_align_daily_returns_with_inf_date_returns_none(self):
        assert align_daily_returns([float("inf"), "20240103"], [0.1, 0.2], ["20240102", "20240103"], [100.0, 101.0]) is None

    def test_valid_values_still_recognized(self):
        assert to_date_key("2023-01-03 09:30:00") == "20230103"
        assert to_date_key(20230103) == "20230103"
        assert to_date_key(20230103.0) == "20230103"
        assert to_date_key(dt.date(2023, 1, 3)) == "20230103"
        assert to_date_key(pd.Timestamp("2023-01-03")) == "20230103"
        assert to_date_key("2023/1/3") == "20230103"


class TestTimeScalarNumericBoundary:
    TTYPE = pa.timestamp("ns")

    def test_int_epoch_seconds_is_rejected_not_silently_1970(self):
        with pytest.raises(KlinePushdownError) as ei:
            time_scalar(self.TTYPE, 1678752000)          # 想表达 2023-03-14；以前 → 1970-01-01 00:00:01.678
        assert "数字" in str(ei.value) and "纳秒" in str(ei.value)

    @pytest.mark.parametrize("v", [20230101, np.int64(20230101), 1678752000.0, np.float64(1.7e9), True])
    def test_other_numeric_forms_rejected(self, v):
        with pytest.raises(KlinePushdownError):
            time_scalar(self.TTYPE, v)

    def test_string_and_datetime_still_accepted(self):
        assert str(time_scalar(self.TTYPE, "2023-03-14")) == "2023-03-14 00:00:00"
        assert str(time_scalar(self.TTYPE, dt.datetime(2024, 6, 1))) == "2024-06-01 00:00:00"
        assert str(time_scalar(self.TTYPE, pd.Timestamp("2024-06-01"))) == "2024-06-01 00:00:00"


def _write_parquet(path):
    import pyarrow.parquet as pq
    t0 = pd.Timestamp("2023-03-10 09:30:00")
    tbl = pa.table({"time": pa.array(pd.date_range(t0, periods=20, freq="D")), "code": pa.array(["A"] * 20)})
    pq.write_table(tbl, path)
    return path


def test_build_kline_filter_numeric_window_is_rejected(tmp_path):
    f = _write_parquet(str(tmp_path / "y.parquet"))
    with pytest.raises(KlinePushdownError):
        build_kline_filter(f, start=20230101, end=20231231)   # 以前：两个边界都落到 1970 → 静默读 0 行


def test_build_kline_filter_string_window_unchanged(tmp_path):
    import pyarrow.parquet as pq
    f = _write_parquet(str(tmp_path / "y.parquet"))
    flt = build_kline_filter(f, start="2023-03-11", end="2023-03-13", inclusive_end=False)
    assert pq.read_table(f, filters=flt).num_rows == 2       # 03-11、03-12（上界不含）


def test_align_daily_returns_dup_bench_day_takes_last():
    # 规格：基准同一天出现多次取最后一个（补这条是为了杀掉「改成取第一个」的变异——现有 59 例都抓不到）
    pairs = align_daily_returns(["20240102", "20240103"], [0.1, 0.2],
                                ["20240102", "20240102", "20240103"], [50.0, 100.0, 101.0])
    assert pairs == [(1, pytest.approx(0.01))]
