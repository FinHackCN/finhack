"""全面测试第二轮（coder，2026-12-20）的对赌测试：上一班只登记、不需要裁决的 8 条 + 复核时发现的同类入口。

D2  market_context.calculate_regulatory_fees —— 费率是数字字符串（conf / 命令行原样进来）时 TypeError；amount=None TypeError、
    NaN 静默返回 NaN。现在：数字字符串按数字算，非数字报 UserFacingError。
D3b library/data.py 里 10 处 `pd.to_datetime(start_date / end_date)` —— 与上一班 D3 同类：数字日期被当纳秒纪元（20200101 → 1970 年），
    静默读全量 / 读空。现在同样明确报错，并用「源码每一处调用前都有闸」的测试防回归。
D4  library/kline.inspectKline —— market / freq 直接拼路径、异常被吞成全 0。现在白名单校验，失败时带 error 键。
D6  datasource_schema.make_daily_time —— nan / 'nan' 静默变 NaT。现在报错并给出示例。
D7  datasource_schema.normalize_kline_units —— '1,200' 这类非数值被静默置 NaN。现在在 notes 里报出来。
D8  core/classes/dictobj.DictObj —— 构造传 list AttributeError；to_json 自引用 RecursionError、set TypeError。现在都是清晰报错。
D9  library/config.Config.get_config —— None 名 TypeError；名字可带路径分隔符 / '..'。现在校验。
CLI-2/CLI-3 project create —— 空路径静默回落默认名；失败信息不清晰（4000 字符路径只看到路径、目标 是文件却写「目录已存在」、/proc 报 FileNotFoundError）。
"""
import datetime as dt
import json
import os
import re
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest

from finhack.library.user_error import UserFacingError

PKG_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ---------------------------------------------------------------- D2 费率

class TestRegulatoryFeesRobustInput:
    def test_numeric_string_rates_are_numbers(self):
        from finhack.library.market_context import calculate_regulatory_fees as f
        assert f(1000.0, False, {"trading_fee_rate": "0.001"}) == pytest.approx(1.0)
        assert f(1000, True, {"trading_fee_rate": "0.001", "trading_levy_rate": "0.0000278"}) == pytest.approx(1.0 + 0.0278)
        assert f(1000.0, False, {"clearing_fee_rate": "0.00002", "clearing_fee_max": "100"}) == pytest.approx(0.02)
        assert f(5000.0, False, {"sec_fee": "0.0000278", "trading_activity_fee": "0.000166"}) == pytest.approx(0.139 + 0.83)

    @pytest.mark.parametrize("settings", [{"trading_fee_rate": "abc"}, {"sec_fee": "1e"}, {"trading_levy_rate": [0.1]}, {"clearing_fee_rate": "0.00002", "clearing_fee_max": "many"}])
    def test_non_numeric_rate_is_a_clear_error(self, settings):
        from finhack.library.market_context import calculate_regulatory_fees as f
        with pytest.raises(UserFacingError) as ei:
            f(1000.0, False, settings)
        assert "不是数字" in str(ei.value)
        assert any(k in str(ei.value) for k in settings), str(ei.value)   # 说清是哪一个键

    @pytest.mark.parametrize("amount", [None, "abc", float("nan"), float("inf"), [1]])
    def test_bad_amount_is_a_clear_error(self, amount):
        from finhack.library.market_context import calculate_regulatory_fees as f
        with pytest.raises(UserFacingError):
            f(amount, True, {"trading_fee_rate": 0.001})

    def test_numeric_string_amount_is_a_number(self):
        from finhack.library.market_context import calculate_regulatory_fees as f
        assert f("1000", True, {"trading_fee_rate": "0.001"}) == pytest.approx(1.0)

    def test_numeric_amount_still_works_including_numpy(self):
        from finhack.library.market_context import calculate_regulatory_fees as f
        assert f(np.float64(1000.0), np.bool_(True), {"trading_fee_rate": np.float64(0.001)}) == pytest.approx(1.0)
        assert f(0.0, False, None) == 0.0


# ---------------------------------------------------------------- D3b data.py 同类入口

class TestDataDateBoundaries:
    def test_helper_rejects_numbers_and_passes_strings_and_datetimes(self):
        from finhack.library.data import _reject_numeric_date as g
        for bad in (20200101, np.int64(20200101), 20200101.0, float("nan"), True):
            with pytest.raises(UserFacingError) as ei:
                g(bad, "start_date")
            assert "纳秒" in str(ei.value) and "start_date" in str(ei.value)
        for ok in ("20200101", "2020-01-01", dt.datetime(2020, 1, 1), pd.Timestamp("2020-01-01"), None):
            assert g(ok, "start_date") is None

    def test_every_to_datetime_of_start_or_end_date_in_data_py_is_guarded(self):
        """防回归：data.py 里每一处 `pd.to_datetime(start_date|end_date)` 的前一行都必须是数字日期闸。"""
        src = open(os.path.join(PKG_ROOT, "finhack", "library", "data.py"), encoding="utf-8").read().split("\n")
        unguarded = []
        hits = 0
        for i, line in enumerate(src):
            if re.search(r"=\s*pd\.to_datetime\((start_date|end_date)\)", line):
                hits += 1
                if not ("_reject_numeric_date(" in src[i - 1] or "_norm_date(" in src[i - 1]):   # P4 裁决后统一成归一化
                    unguarded.append(i + 1)
        assert hits >= 6, hits                      # 已知的调用点有 10 处；少了说明有人删了入口测试也要跟着改
        assert unguarded == [], unguarded


# ---------------------------------------------------------------- D4 inspectKline

def _sandbox(tmp_path):
    from finhack.library import kline as kl
    root = tmp_path / "data"
    (root / "market" / "kline" / "codebased" / "cn_stock" / "1d" / "2024").mkdir(parents=True)
    (root / "market" / "kline" / "codebased" / "cn_stock" / "1d" / "2024" / "000001.csv").write_text(
        "20240102,1,1,1,1,1,1\n20240103,1,1,1,1,1,1\n", encoding="utf-8")
    outside = tmp_path / "outside" / "k" / "2024"          # 在数据目录之外；年份子目录布局与 inspectKline 期待的一致
    outside.mkdir(parents=True)
    (outside / "SECRET.csv").write_text("20010101,1,1,1,1,1,1\n20010102,1,1,1,1,1,1\n", encoding="utf-8")
    return kl, root


class TestInspectKlineValidatesInput:
    def test_normal_market_still_works(self, tmp_path):
        kl, root = _sandbox(tmp_path)
        kl.DATA_DIR = str(root)
        r = kl.inspectKline("cn_stock", "1d")
        assert r["codebased_files"] == 1 and r["code_count"] == 1 and "error" not in r

    @pytest.mark.parametrize("market,freq", [("../../../../outside", "k"), ("../k", "k"), ("a\x00b", "1d"), ("", "1d"), ("cn stock", "1d")])
    def test_path_like_or_malformed_names_are_rejected(self, tmp_path, market, freq):
        kl, root = _sandbox(tmp_path)
        kl.DATA_DIR = str(root)
        r = kl.inspectKline(market, freq)
        assert r.get("error"), r                   # 必须带 error，而不是「看起来没数据」
        assert r["codebased_files"] == 0 and r["code_count"] == 0 and r["start_date"] is None

    def test_wrong_type_is_rejected_not_swallowed(self, tmp_path):
        kl, root = _sandbox(tmp_path)
        kl.DATA_DIR = str(root)
        assert kl.inspectKline(["a"], "1d").get("error")
        assert kl.inspectKline(None, None).get("error")


# ---------------------------------------------------------------- D6 make_daily_time

class TestMakeDailyTimeRejectsNulls:
    @pytest.mark.parametrize("dates", [[float("nan")], ["nan"], [None], ["20230103", "NaN"], ["null"]])
    def test_null_like_dates_are_a_clear_error(self, dates):
        from finhack.library.datasource_schema import make_daily_time
        with pytest.raises(UserFacingError) as ei:
            make_daily_time(dates, "cn_stock")
        assert "交易日" in str(ei.value)

    def test_valid_dates_unchanged(self):
        from finhack.library.datasource_schema import make_daily_time
        assert list(make_daily_time(["20230103"], "cn_stock")) == ["2023-01-03 09:30:00+08:00"]
        assert len(make_daily_time([], "cn_stock")) == 0


# ---------------------------------------------------------------- D7 normalize_kline_units notes

class TestNormalizeKlineUnitsReportsCoercedValues:
    def test_thousands_separator_strings_are_reported_in_notes(self):
        from finhack.library.datasource_schema import normalize_kline_units as f
        out, notes = f(pd.DataFrame({"volume": ["1,200", "--", "3"], "amount": ["1000", "x", "3000"]}), "cn_stock", "1d")
        assert any("volume 有 2 个非数值被置空" in n and "'1,200'" in n for n in notes), notes
        assert any("amount" in n for n in notes), notes
        assert out["volume"].tolist()[1:] == [float("nan"), 0.03] or pd.isna(out["volume"].iloc[1])

    def test_clean_data_has_no_notes(self):
        from finhack.library.datasource_schema import normalize_kline_units as f
        out, notes = f(pd.DataFrame({"volume": [100.0, 200.0], "amount": [1000.0, 2000.0]}), "cn_stock", "1d")
        assert notes == [] and out["volume"].tolist() == [1.0, 2.0]

    def test_column_is_reported_once_even_if_converted_twice(self):
        from finhack.library.datasource_schema import UnitSpec, normalize_kline_units as f
        src = UnitSpec(volume_unit='股', amount_unit='元', shares_per_volume=100, yuan_per_amount=1000, vwap_check=False)
        out, notes = f(pd.DataFrame({"volume": ["1,200"], "amount": ["1,000"]}), "cn_stock", "1d", source=src)
        assert sum("volume" in n for n in notes) == 1 and sum("amount" in n for n in notes) == 1, notes


# ---------------------------------------------------------------- D8 DictObj

class TestDictObjEdges:
    def test_non_dict_constructor_is_a_clear_error(self):
        from finhack.core.classes.dictobj import DictObj
        for bad in ([1, 2], "ab", 5, {1, 2}):
            with pytest.raises(UserFacingError) as ei:
                DictObj(bad)
            assert "字典" in str(ei.value)
        assert list(DictObj(None).keys()) == [] and list(DictObj({}).keys()) == []

    def test_to_json_cycle_is_a_clear_error(self):
        from finhack.core.classes.dictobj import DictObj
        d = DictObj({"a": 1})
        d.push("self", d)
        with pytest.raises(UserFacingError) as ei:
            d.to_json()
        assert "循环引用" in str(ei.value)

    def test_to_json_non_serializable_values_are_written_as_strings(self):
        from finhack.core.classes.dictobj import DictObj
        s = DictObj({"b": {1, 2}, "c": {3, 4}}).to_json()
        assert isinstance(s, str) and json.loads(s)["b"] in ("{1, 2}", "{1,2}")

    def test_to_json_normal_content_unchanged(self):
        from finhack.core.classes.dictobj import DictObj
        s = DictObj({"a": 1, "b": {"c": 2}, "d": "中文"}).to_json()
        assert json.loads(s) == {"a": 1, "b": {"c": 2}, "d": "中文"}


# ---------------------------------------------------------------- D9 Config name validation

class TestConfigNameValidation:
    @pytest.mark.parametrize("name", [None, "", "   ", "/etc/passwd", "../../etc/passwd", "conf/../conf/trader", "..", "a\x00b"])
    def test_bad_names_are_clear_errors(self, tmp_path, monkeypatch, name):
        from finhack.library.config import Config
        monkeypatch.setenv("FINHACK_CONFIG_DIR", str(tmp_path) + os.sep)
        with pytest.raises(UserFacingError) as ei:
            Config.get_config(name)
        assert "配置名" in str(ei.value) or "配置文件名" in str(ei.value)

    def test_good_names_still_work(self, tmp_path, monkeypatch):
        from finhack.library.config import Config
        (tmp_path / "trader.conf").write_text("[default]\ncommission=0.0003\n", encoding="utf-8")
        monkeypatch.setenv("FINHACK_CONFIG_DIR", str(tmp_path) + os.sep)
        assert Config.get_config("trader") == {"commission": "0.0003"}
        assert Config.get_config("nope_none") == {}
        assert Config.get_section_list("trader") == ["default"]


# ---------------------------------------------------------------- CLI-2 / CLI-3 project create

def _cli(args, cwd):
    env = {"HOME": str(cwd), "PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
           "PYTHONDONTWRITEBYTECODE": "1", "PYTHONWARNINGS": "ignore", "PYTHONPATH": PKG_ROOT}
    return subprocess.run([sys.executable, "-m", "finhack.core.command.finhack"] + args, cwd=str(cwd), env=env,
                          capture_output=True, text=True, timeout=90, stdin=subprocess.DEVNULL)


class TestProjectCreateMessages:
    @pytest.mark.parametrize("args", [["project_path="], ["-p", ""], ["--project_path="]])
    def test_empty_path_is_an_error_not_a_default_name(self, tmp_path, args):
        p = _cli(["project", "create"] + args, tmp_path)
        out = p.stdout + p.stderr
        assert p.returncode != 0 and "路径为空" in out, (p.returncode, out[-300:])
        assert "Traceback" not in out
        assert os.listdir(tmp_path) == [], os.listdir(tmp_path)          # 没有偷偷建 project_<时间戳>

    def test_existing_file_is_reported_as_a_file(self, tmp_path):
        (tmp_path / "afile").write_text("x", encoding="utf-8")
        p = _cli(["project", "create", "-p", "afile"], tmp_path)
        assert p.returncode != 0 and "同名文件" in p.stdout
        assert os.listdir(tmp_path) == ["afile"]

    def test_unwritable_location_explains_instead_of_bare_os_error(self, tmp_path):
        p = _cli(["project", "create", "-p", "/proc/forbidden/x"], tmp_path)
        out = p.stdout + p.stderr
        assert p.returncode != 0 and "创建失败" in out
        assert "不可写" in out and "Traceback" not in out
        assert os.listdir(tmp_path) == []

    def test_overlong_path_message_puts_the_reason_first(self, tmp_path):
        p = _cli(["project", "create", "-p", str(tmp_path / ("x" * 4000))], tmp_path)
        out = p.stdout + p.stderr
        assert p.returncode != 0
        assert out.startswith("创建失败"), out[:200]
        # 原因在路径之前：前 120 个字符里必须有人话（原来 4000 个 x 把提示全挤出屏幕）
        assert any(w in out[:120] for w in ("路径过长", "上级目录", "不可写", "只读", "没有写权限")), out[:120]
        assert re.search(r"共 \d+ 字符", out), out[-120:]

    def test_normal_create_still_works(self, tmp_path):
        p = _cli(["project", "create", "-p", "ok"], tmp_path)
        assert p.returncode == 0 and (tmp_path / "ok" / ".proj").exists()
        assert "创建完毕" in p.stdout


class TestNormDateUnification:
    """P4 裁决：整数日期不再报错，按 m2 的口径归一；字符串（含时间）/ datetime / None 原样；认不出才报错。"""

    def test_int_and_numpy_int_are_normalized(self):
        from finhack.library.data import _norm_date
        assert _norm_date(20200101, "start_date") == "20200101"
        assert _norm_date(np.int64(20200101), "end_date") == "20200101"

    def test_strings_datetimes_and_none_pass_through_unchanged(self):
        from finhack.library.data import _norm_date
        for v in ("20200101", "2024-01-03 09:30:00", "2024-1-3", None, dt.datetime(2024, 1, 3), pd.Timestamp("2024-01-03")):
            assert _norm_date(v, "start_date") is v

    @pytest.mark.parametrize("bad", [2024013, 20241301, True, float("nan"), 20200101.5, 1234567890123])
    def test_unrecognizable_numbers_are_clear_errors(self, bad):
        from finhack.library.data import _norm_date
        with pytest.raises(ValueError) as ei:
            _norm_date(bad, "start_date")
        assert "start_date" in str(ei.value)
