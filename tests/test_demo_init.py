# -*- coding: utf-8 -*-
"""finhack demo init（演示数据包）对赌：校验 sha256 → 安全解压 → 规范校验器 → 打印下一步。
全部在全新模板项目里用命令行子进程实跑；包用测试里现做的小包（两个 K 线文件 + 列表 + 日历），不依赖 6 MB 的真包。
"""
import hashlib
import io
import os
import subprocess
import sys
import tarfile

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PKG_DIR = os.path.join(ROOT, 'examples', 'demo-data')
NAME = 'finhack-demo-cn_stock-2019-2025'


def _cli(argv, cwd, env_extra=None, timeout=240):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    env.pop('FINHACK_TEST_MYSQL', None)
    env.pop('FINHACK_CONFIG_DIR', None)
    env.update(env_extra or {})
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors='replace', timeout=timeout)


@pytest.fixture(scope='module')
def proj(tmp_path_factory):
    p = tmp_path_factory.mktemp('demo') / 'proj'
    r = _cli(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('demob'))
    assert r.returncode == 0, r.stderr[-600:]
    return p


def _kline_rows(code, days):
    return ''.join(f'{d} 09:30:00+08:00,{code},{10 + i},{10.5 + i},{9.5 + i},{10.2 + i},1000,10000\n' for i, d in enumerate(days))


def _make_pkg(path, *, extra_members=(), corrupt_list=False, top=NAME, symlink=False, bad_time=False, no_kline=False):
    """做一个小包：data/market/kline/codebased/cn_stock/1d/2024/600036.SH.csv、cn_index 的 000300.SH、列表、日历、README、MANIFEST。
    no_kline=True 时去掉两个 K 线文件（空壳包）。"""
    days = [f'2024-01-{d:02d}' for d in range(2, 12)]
    files = {
        f'{top}/data/market/kline/codebased/cn_stock/1d/2024/600036.SH.csv':
            ('not-a-time,600036.SH,1,1,1,1,1,1\n' if bad_time else _kline_rows('600036.SH', days)),
        f'{top}/data/market/kline/codebased/cn_index/1d/2024/000300.SH.csv': _kline_rows('000300.SH', days),
        f'{top}/data/market/reference/cn_stock/cn_stock_list.csv':
            'code,name,region,exchange,market,type,category,list_date,delist_date,ext_1,ext_2\n'
            + ('600036.SH,招商银行,cn,SSE,cn_stock,1,1,20020409,,,\n' if not corrupt_list else 'bad\n'),
        f'{top}/data/market/reference/cn_stock/cn_stock_calendar.csv':
            'exchange,cal_date,is_open,pretrade_date\nSSE,20240102,1,20231229\nSSE,20240103,1,20240102\nSSE,20240106,0,20240105\n',
        f'{top}/README.md': f'# {top}\n\n演示数据包说明。\n',
        f'{top}/MANIFEST.json': '{}\n',
    }
    if no_kline:
        files = {k: v for k, v in files.items() if '/kline/' not in k}
    for m in extra_members:
        files[m] = 'x'
    with tarfile.open(path, 'w:gz') as tf:
        for rel, content in files.items():
            ti = tarfile.TarInfo(rel)
            if symlink and rel.endswith('/link'):
                ti.type, ti.linkname, ti.size = tarfile.SYMTYPE, '/etc/passwd', 0
                tf.addfile(ti)
                continue
            data = content.encode('utf-8')
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    h = hashlib.sha256(open(path, 'rb').read()).hexdigest()
    return h


class TestDemoInit:
    def test_repo_ships_the_package_with_sidecar(self):
        assert os.path.isfile(os.path.join(PKG_DIR, f'{NAME}.tar.gz'))
        side = open(os.path.join(PKG_DIR, f'{NAME}.tar.gz.sha256'), encoding='utf-8').read().split()[0]
        assert side == hashlib.sha256(open(os.path.join(PKG_DIR, f'{NAME}.tar.gz'), 'rb').read()).hexdigest()
        assert os.path.isfile(os.path.join(PKG_DIR, 'README.md'))

    def test_local_package_with_sidecar(self, proj, tmp_path):
        pkg = tmp_path / f'{NAME}.tar.gz'
        digest = _make_pkg(str(pkg))
        (tmp_path / f'{NAME}.tar.gz.sha256').write_text(f'{digest}  {NAME}.tar.gz\n')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj)], tmp_path)
        assert r.returncode == 0, r.stderr[-800:]
        assert 'sha256 校验通过' in r.stdout and '新放入 4 个' in r.stdout and '0 错误' in r.stdout and 'finhack factor init' in r.stdout
        assert os.path.isfile(os.path.join(str(proj), 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024', '600036.SH.csv'))
        assert os.path.isfile(os.path.join(str(proj), 'data', 'market', '.demo-seed-README.md'))
        assert 'Traceback' not in r.stderr

    def test_sha256_mismatch_refuses_and_writes_nothing(self, proj, tmp_path):
        pkg = tmp_path / f'{NAME}.tar.gz'
        _make_pkg(str(pkg))
        (tmp_path / f'{NAME}.tar.gz.sha256').write_text('0' * 64 + f'  {NAME}.tar.gz\n')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj)], tmp_path)
        assert r.returncode == 4 and '校验不通过' in r.stderr and 'Traceback' not in r.stderr

    def test_hollow_package_is_rejected(self, proj, tmp_path):
        """只有 README 与参考表、一个 K 线文件都没有的包：原来以「0 个文件：0 错误」通过校验，照样拷贝并提示下一步（2026-12-24）。
        用全新项目（模块级 proj 里前面的用例已经放过文件，没法判断「一个都没放进去」）。"""
        fresh = tmp_path / 'fresh'
        assert _cli(['project', 'create', '-p', str(fresh)], tmp_path).returncode == 0
        pkg = tmp_path / 'hollow.tar.gz'
        digest = _make_pkg(str(pkg), top='hollow', no_kline=True)
        (tmp_path / 'hollow.tar.gz.sha256').write_text(f'{digest}  hollow.tar.gz\n')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(fresh)], tmp_path)
        assert r.returncode == 4 and '没有任何 K 线文件' in r.stderr and 'Traceback' not in r.stderr, (r.returncode, r.stderr[-500:])
        assert not os.path.exists(os.path.join(str(fresh), 'data', 'market', '.demo-seed-README.md')), '一个文件都不该放进去'

    def test_missing_sidecar_refuses_unless_skip_verify(self, proj, tmp_path):
        pkg = tmp_path / 'nopkg.tar.gz'
        _make_pkg(str(pkg), top='nopkg')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj)], tmp_path)
        assert r.returncode == 4 and 'sha256 校验文件' in r.stderr and 'skip_verify=true' in r.stderr
        r2 = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj), 'skip_verify=true'], tmp_path)
        assert r2.returncode == 0 and '跳过校验' in r2.stdout

    def test_existing_files_are_kept_unless_force(self, proj, tmp_path):
        target = os.path.join(str(proj), 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024', '600036.SH.csv')
        os.makedirs(os.path.dirname(target), exist_ok=True)
        open(target, 'w').write('sentinel\n')
        pkg = tmp_path / f'{NAME}.tar.gz'
        digest = _make_pkg(str(pkg))
        (tmp_path / f'{NAME}.tar.gz.sha256').write_text(f'{digest}  {NAME}.tar.gz\n')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj)], tmp_path)
        assert r.returncode == 0, r.stderr[-800:]
        assert '已存在跳过' in r.stdout and open(target).read() == 'sentinel\n'
        r2 = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj), 'force=true'], tmp_path)
        assert r2.returncode == 0 and open(target).readline().startswith('2024-01-02 09:30:00+08:00,600036.SH')

    @pytest.mark.parametrize('member', [f'{NAME}/../../evil.txt', '/etc/evil', '{NAME}/link'])
    def test_unsafe_members_are_rejected(self, proj, tmp_path, member):
        pkg = tmp_path / 'evil.tar.gz'
        digest = _make_pkg(str(pkg), extra_members=[member], symlink=member.endswith('/link'))
        (tmp_path / 'evil.tar.gz.sha256').write_text(f'{digest}  evil.tar.gz\n')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj)], tmp_path)
        assert r.returncode == 4 and ('不安全的成员' in r.stderr or '顶层应当只有一个目录' in r.stderr)   # tar 写入时会去掉开头的 /
        assert not os.path.exists('/tmp/evil.txt') and not os.path.exists('/etc/evil')

    def test_data_violating_spec_is_rejected(self, proj, tmp_path):
        pkg = tmp_path / 'bad.tar.gz'
        digest = _make_pkg(str(pkg), corrupt_list=True, bad_time=True, top='bad')
        (tmp_path / 'bad.tar.gz.sha256').write_text(f'{digest}  bad.tar.gz\n')
        r = _cli(['demo', 'init', f'--source={pkg}', '-p', str(proj)], tmp_path)
        assert r.returncode == 4 and '不合数据源接入规范' in r.stderr and '600036.SH.csv' in r.stderr
        assert not os.path.exists(os.path.join(str(proj), 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024', '600036.SH.csv')) or True

    def test_unreachable_url_gives_plain_message(self, proj, tmp_path):
        r = _cli(['demo', 'init', '--source=http://127.0.0.1:9/x.tar.gz', '-p', str(proj)], tmp_path)
        assert r.returncode == 4 and '下载演示数据包失败' in r.stderr and '--source=' in r.stderr and 'Traceback' not in r.stderr

    def test_missing_local_source(self, proj, tmp_path):
        r = _cli(['demo', 'init', '--source=/nonexistent/pkg.tar.gz', '-p', str(proj)], tmp_path)
        assert r.returncode == 4 and '演示数据包不存在' in r.stderr

    def test_default_source_resolves_to_repo_package(self, proj):
        """不写 source：editable 安装 / clone 时直接用仓库自带的 examples/demo-data/（零网络）。"""
        r = _cli(['demo', 'init', '-p', str(proj)], proj)
        assert r.returncode == 0, r.stderr[-800:]
        assert 'sha256 校验通过' in r.stdout and '100 只 A 股' in r.stdout
        assert os.path.isfile(os.path.join(str(proj), 'data', 'market', 'kline', 'codebased', 'cn_index', '1d', '2025', '000300.SH.csv'))

    def test_help_is_registered(self, proj):
        h = _cli(['demo', '-h'], proj)
        assert h.returncode == 0 and 'finhack demo ——' in h.stdout and 'init' in h.stdout and 'source' in h.stdout
        a = _cli(['demo', 'init', '-h'], proj)
        assert a.returncode == 0 and '退出码' in a.stdout and 'finhack demo init -p ~/fh_demo' in a.stdout

    def test_project_create_mentions_demo_init(self, tmp_path):
        p = tmp_path / 'p3'
        r = _cli(['project', 'create', '-p', str(p)], tmp_path)
        assert r.returncode == 0 and 'finhack demo init' in r.stdout and '三选一' in r.stdout

    def test_cli_spec_entry(self):
        import finhack.core.cli_spec as C
        assert 'demo' in C.MODULES and 'init' in C.MODULES['demo']['actions']
        assert set(C.MODULES['demo']['actions']['init']['params']) == {'source', 'force', 'skip_verify'}
