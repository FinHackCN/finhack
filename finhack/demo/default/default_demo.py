"""finhack demo init：把演示数据包解压进项目 data/market/（校验 sha256 → 安全解压 → 规范校验器逐文件验 → 打印下一步）。

source 的解析顺序（都不给时）：
  1. 命令行 source=<路径或 URL>；
  2. 仓库自带的 examples/demo-data/<默认包名>.tar.gz（clone / pip install -e 之后就有，零网络）；
  3. GitHub Release 的附件（需要能访问 github.com）。
sha256 校验：同目录的 <包名>.tar.gz.sha256；没有校验文件就不解压（skip_verify=true 才放行）。
已有文件：默认不覆盖（只补缺的），force=true 才覆盖。
"""
import glob
import hashlib
import os
import shutil
import sys
import tarfile
import tempfile
import urllib.request

from finhack.library.user_error import UserFacingError

DEFAULT_PACKAGE = 'finhack-demo-cn_stock-2019-2025'
RELEASE_URL = f'https://github.com/FinHackCN/finhack/releases/latest/download/{DEFAULT_PACKAGE}.tar.gz'


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def _expected_sha256(source_path, url=''):
    """校验值：本地 sidecar → URL 的 .sha256 → None（没有）。"""
    side = source_path + '.sha256'
    if source_path and os.path.isfile(side):
        return open(side, encoding='utf-8').read().split()[0].strip()
    if url:
        try:
            with urllib.request.urlopen(url + '.sha256', timeout=30) as r:
                return r.read().decode('utf-8').split()[0].strip()
        except Exception:  # noqa: BLE001
            return None
    return None


def _download(url, dest):
    try:
        with urllib.request.urlopen(url, timeout=60) as r, open(dest, 'wb') as f:
            shutil.copyfileobj(r, f)
    except Exception as e:  # noqa: BLE001
        raise UserFacingError(
            f'下载演示数据包失败：{url}\n'
            f'  原因：{e}\n'
            f'  怎么办：① 网络不通时用本地包：finhack demo init --source=/path/{DEFAULT_PACKAGE}.tar.gz；\n'
            f'            ② 或者按 docs/数据采集.md 自己采（akshare 免费源无需 token）：finhack collector run --vendor=akshare limit=50') from e


def resolve_source(source, project_path):
    """返回 (本地 tar.gz 路径, 是否临时文件, 下载 URL 或 '')。"""
    if source:
        if source.startswith('http://') or source.startswith('https://'):
            tmp = os.path.join(tempfile.gettempdir(), os.path.basename(source))
            expected = _expected_sha256('', source)
            _download(source, tmp)
            return tmp, True, source, expected
        path = os.path.abspath(source)
        if not os.path.isfile(path):
            raise UserFacingError(f'演示数据包不存在：{path}\n  怎么办：给一个 finhack-demo-*.tar.gz 的路径，或不写 source 用自带的包。')
        return path, False, '', _expected_sha256(path)
    # 2. 仓库自带
    import finhack
    # finhack/__init__.py → 包目录 → 仓库根（editable 安装 / clone 时 examples/ 就在这里；wheel 安装没有 examples/，走 Release）
    repo = os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__)))
    local = os.path.join(repo, 'examples', 'demo-data', f'{DEFAULT_PACKAGE}.tar.gz')
    if os.path.isfile(local):
        return local, False, '', _expected_sha256(local)
    # 3. Release
    tmp = os.path.join(tempfile.gettempdir(), f'{DEFAULT_PACKAGE}.tar.gz')
    expected = _expected_sha256('', RELEASE_URL)
    _download(RELEASE_URL, tmp)
    return tmp, True, RELEASE_URL, expected


def safe_extract(tgz, dest_dir):
    """只允许顶层目录下的普通文件 / 目录（拒绝绝对路径、..、符号链接、设备文件）。返回顶层目录名。"""
    with tarfile.open(tgz, 'r:gz') as tf:
        members = tf.getmembers()
        tops = set()
        for m in members:
            name = m.name.lstrip('./')
            parts = [p for p in name.split('/') if p not in ('', '.')]
            if not parts or name.startswith('/') or '..' in parts or m.issym() or m.islnk() or not (m.isfile() or m.isdir()):
                raise UserFacingError(f'演示数据包里有不安全的成员：{m.name}（只允许普通文件与目录，且都在顶层目录下）')
            tops.add(parts[0])
            m.name = '/'.join(parts)
        if len(tops) != 1:
            raise UserFacingError(f'演示数据包顶层应当只有一个目录，现在是：{sorted(tops)}')
        tf.extractall(dest_dir, members=members)
        return tops.pop()


def _validate_market(market_dir):
    """用数据源接入规范的校验器逐文件验（K 线 / 列表 / 复权 / 日历）。返回 (文件数, 其中的 K 线文件数, 错误列表)。"""
    import pandas as pd
    from finhack.library import datasource_schema as D
    errors, n, n_kline = [], 0, 0
    for market in ('cn_stock', 'cn_index', 'hk_stock', 'us_stock', 'global_cryptospot', 'cn_fund'):
        for path in sorted(glob.glob(os.path.join(market_dir, 'kline', 'codebased', market, '1d', '*', '*.csv'))):
            r = D.validate_kline(D.read_kline_csv(path), market=market, freq='1d')
            n += 1
            n_kline += 1
            if not r.ok:
                errors.append(f'{os.path.relpath(path, market_dir)}: {r.errors[:2]}')
    ref = os.path.join(market_dir, 'reference')
    for lst in sorted(glob.glob(os.path.join(ref, '*', '*_list.csv'))):
        r = D.validate_list(pd.read_csv(lst))
        n += 1
        if not r.ok:
            errors.append(f'{os.path.relpath(lst, market_dir)}: {r.errors[:2]}')
    for adj in sorted(glob.glob(os.path.join(ref, '*', '*_adj.csv'))):
        r = D.validate_adj(pd.read_csv(adj))
        n += 1
        if not r.ok:
            errors.append(f'{os.path.relpath(adj, market_dir)}: {r.errors[:2]}')
    for cal in sorted(glob.glob(os.path.join(ref, '*', '*_calendar.csv'))):
        r = D.validate_calendar(pd.read_csv(cal))
        n += 1
        if not r.ok:
            errors.append(f'{os.path.relpath(cal, market_dir)}: {r.errors[:2]}')
    return n, n_kline, errors


class DefaultDemo:
    def __init__(self, args):
        self.args = args

    def init(self):
        project = getattr(self.args, 'project_path', None) or os.getcwd()
        market_dir = os.path.join(project, 'data', 'market')
        force = str(getattr(self.args, 'force', False)).lower() in ('1', 'true', 'yes', 'on')
        skip_verify = str(getattr(self.args, 'skip_verify', False)).lower() in ('1', 'true', 'yes', 'on')
        source = (getattr(self.args, 'source', None) or '').strip()
        tgz, is_tmp, url, expected = resolve_source(source, project)
        try:
            digest = _sha256_file(tgz)
            if expected is None:
                if not skip_verify:
                    raise UserFacingError(
                        f'没有找到演示数据包的 sha256 校验文件（{os.path.basename(tgz)}.sha256），不放心解压。\n'
                        f'  怎么办：把随包发布的 .sha256 放到包旁边；确认包可信就加 skip_verify=true。')
                print(f'【finhack】没有 sha256 校验文件，按 skip_verify=true 跳过校验（包 {tgz}）')
            elif digest != expected:
                raise UserFacingError(
                    f'演示数据包校验不通过：\n  文件 {tgz}\n  实际 {digest}\n  期望 {expected}\n'
                    f'  怎么办：包可能没下完或被改过，重新下载 / 重新拷贝后再跑。')
            else:
                print(f'sha256 校验通过：{digest[:16]}…  {os.path.basename(tgz)}')
            with tempfile.TemporaryDirectory(prefix='finhack-demo-') as tmp:
                top = safe_extract(tgz, tmp)
                pkg = os.path.join(tmp, top)
                src_market = os.path.join(pkg, 'data', 'market')
                if not os.path.isdir(src_market):
                    raise UserFacingError(f'演示数据包里没有 data/market/：{top}（不是 finhack 演示数据包）')
                # 先验包、再拷贝：校验的是包里的文件（项目里用户自己的旧文件好坏不归这次管），坏了就一个字节都不放进去
                n_checked, n_kline, errors = _validate_market(src_market)
                if n_kline == 0:
                    # 【2026-12-24】空壳包（只有 README / 参考表，一个 K 线文件都没有）原来会以「0 个文件：0 错误」通过校验
                    raise UserFacingError(f'演示数据包里没有任何 K 线文件（{top}/data/market/kline/codebased/<市场>/1d/<年>/*.csv 一个都没找到）'
                                          '——不是行情包，一个文件都没放进去。')
                if errors:
                    print('数据源接入规范的校验器发现问题：', file=sys.stderr)
                    for e in errors[:8]:
                        print('  ' + str(e), file=sys.stderr)
                    raise UserFacingError(f'演示数据包有 {len(errors)} 处不合数据源接入规范（上面列出），一个文件都没放进去；请换一份包。')
                n_total, n_copied, n_skipped = 0, 0, 0
                for root, _dirs, files in os.walk(src_market):
                    for fn in files:
                        s = os.path.join(root, fn)
                        rel = os.path.relpath(s, src_market)
                        d = os.path.join(market_dir, rel)
                        n_total += 1
                        if os.path.exists(d) and not force:
                            n_skipped += 1
                            continue
                        os.makedirs(os.path.dirname(d), exist_ok=True)
                        shutil.copyfile(s, d)
                        n_copied += 1
                # 包里的 README / MANIFEST 留一份在项目里（以后想知道数据是哪来的）
                os.makedirs(market_dir, exist_ok=True)
                for extra in ('README.md', 'MANIFEST.json'):
                    s = os.path.join(pkg, extra)
                    if os.path.isfile(s):
                        shutil.copyfile(s, os.path.join(market_dir, f'.demo-seed-{extra}'))
                print(f'演示数据包 {top}：{n_total} 个文件，新放入 {n_copied} 个，已存在跳过 {n_skipped} 个'
                      + ('' if n_skipped == 0 else '（要覆盖加 force=true）'))
                print(f'按数据源接入规范校验包内 {n_checked} 个文件：0 错误')
                readme = os.path.join(pkg, 'README.md')
                if os.path.isfile(readme):
                    head = [l for l in open(readme, encoding='utf-8').read().split('\n') if l.strip()][:3]
                    for l in head:
                        print('  ' + l.lstrip('# '))
        finally:
            if is_tmp and os.path.exists(tgz):
                try:
                    os.remove(tgz)
                except OSError:
                    pass
        print(f'行情已在 {market_dir}\n接下来：finhack factor init（行情 → 基础字段入库），然后按 docs/快速开始.md 第 4 步往下走。')
        return 0
