# -*- coding: utf-8 -*-
"""import lightgbm 的统一入口。

【B136 2026-12-15】macOS 上 pip 安装的 lightgbm 依赖系统库 libomp：机器上没有 libomp 时 `import lightgbm` 抛的不是
ModuleNotFoundError，而是
    OSError: dlopen(…/lightgbm/lib/lib_lightgbm.dylib, …): Library not loaded: @rpath/libomp.dylib
原样抛出来像是 finhack 装坏了。这里只对这两种情况改写成带做法的 ImportError（错误类型不变，现有 except ImportError 仍然接得住）：
  · 缺 libomp            → 「macOS 上 pip 安装的 lightgbm 依赖系统库 libomp：先执行 brew install libomp」
  · lightgbm 根本没装     → 「在 finhack 的环境里执行 pip install -e .」
其他异常原样抛出（原始异常挂在 __cause__ 上）。
"""
_LIBOMP_MARKS = ('libomp', 'lib_lightgbm')


def import_lightgbm():
    """返回 lightgbm 模块；失败时见模块说明。"""
    try:
        import lightgbm as lgb
    except ModuleNotFoundError as e:
        raise ImportError(
            "导入 lightgbm 失败：lightgbm 没有装。在 finhack 的环境里执行 `pip install -e .`"
            "（依赖按 requirements.txt 的锁定版本安装）。"
            f"原始错误：{type(e).__name__}: {e}") from e
    except (ImportError, OSError) as e:
        msg = str(e)
        if not any(m in msg for m in _LIBOMP_MARKS):
            raise
        raise ImportError(
            "导入 lightgbm 失败：macOS 上 pip 安装的 lightgbm 依赖系统库 libomp，先执行 `brew install libomp` 再重试"
            "（Linux / Windows 不需要；见 README「安装」的 macOS 说明）。"
            f"原始错误：{type(e).__name__}: {msg[:300]}") from e
    return lgb
