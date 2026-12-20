# 贡献指南

## 开发环境

- Python 3.11 ～ 3.13（3.11 需 ≥ 3.11.5），与 `setup.py` 的 `python_requires` 一致。

```bash
git clone https://github.com/FinHackCN/finhack.git && cd finhack
python3.12 -m venv .venv && source .venv/bin/activate
python -m pip install --upgrade pip
pip install -e ".[dev]"                  # 依赖按 requirements.txt 的精确版本装；.[dev] 带 pytest
```

- 跑测试不需要 MySQL / Redis / 行情 / 网络：`python -m pytest -q tests`。本机 3307 端口上有 `script/docker.sh` 起的 MySQL 时会多跑几例库用例，没有就自动跳过（`FINHACK_TEST_MYSQL=0` 可强制跳过）。
- 跑单个用例：`python -m pytest tests/test_xxx.py -q`。安装与各模块的用法见 [docs/安装.md](docs/安装.md)、[docs/快速开始.md](docs/快速开始.md)。

## 提 issue / 提 PR

- 一个 PR 只做一件事；先开 Issue 说清问题或需求：复现命令、环境（OS / Python 版本 / commit）、实际输出与退出码、你期望的结果。
- 修 bug 的 PR 请带一个「修前红 → 修后绿」的测试（放进 `tests/`，零网络、不依赖外部服务）。
- 改了行为就同步文档（`README.md` / `docs/` 对应页）和 `CHANGELOG.md`；文档里的命令与输出要来自真实执行，不要手写输出，不要写自己机器上的绝对路径（有守护测试会拦）。
- CI（`.github/workflows/ci.yml`）必须全绿：Linux × Python 3.11 / 3.12 / 3.13 的全量测试 + 命令行冒烟，以及 macOS / Windows 的安装 + 冒烟。

## 代码风格

- 没有强制的格式化工具：跟随所在文件的现有风格（4 空格缩进；中文注释写清「为什么」）。
- 面向用户的错误要说清「缺什么、怎么办」——框架里是 `UserFacingError`（中文指引 + 约定退出码，见 [docs/命令行参考.md](docs/命令行参考.md)）；不要静默吞异常。
- 新依赖要说明理由、在 `requirements.txt` 里钉精确版本，且三个支持的 Python 版本都要有预编译 wheel（TA-Lib 之类的 C 扩展尤其如此）。
- 临时开关 / 覆盖类的设置优先用项目配置文件，实在要环境变量的，登记到 [docs/命令行参考.md](docs/命令行参考.md) 的「环境变量」一节。

## 提交信息

`<类型>: 一句话说清改了什么、为什么`，类型用 `fix` / `docs` / `ci` / `test` / `feat` / `chore`，正文用中文；一次提交只做一件事。改文档与改代码分开提交。

## 联系

GitHub Issue / Discussion；商业许可见 `README.md`。安全问题请走 [SECURITY.md](SECURITY.md)；求助顺序与报问题要附的信息见 [SUPPORT.md](SUPPORT.md)；参与社区前请读 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)。写文档的规矩与合入前的验收清单见 [docs/文档规范.md](docs/文档规范.md)。
