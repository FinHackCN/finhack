# -*- coding: utf-8 -*-
"""GitHub wiki 同步（2026-12-21）：script/wiki_sync.py + .github/workflows/wiki-sync.yml 两件配套，守它们不漂移。

wiki 是独立的 git 仓库，不跟着 main 自动变；工作流在每次推送到 main（改了 docs/ 等）时用脚本把 docs/ 转成 wiki 页并推送。
2026-12-18 的教训：图片目录写错（docs/ 而不是 docs/assets/）时预检只比文件名，线上 20 张图全 404——所以这里的自检按完整路径核对。
这些测试零网络：只读仓库里的文件。"""
import glob
import importlib.util
import os
import re

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows', 'wiki-sync.yml')
MK = os.path.join(ROOT, 'mkdocs.yml')
DOCS = os.path.join(ROOT, 'docs')


def _load():
    spec = importlib.util.spec_from_file_location('wiki_sync', os.path.join(ROOT, 'script', 'wiki_sync.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope='module')
def mod():
    return _load()


@pytest.fixture(scope='module')
def wf():
    with open(WF, encoding='utf-8') as f:
        return yaml.safe_load(f)


@pytest.fixture(scope='module')
def pages(mod):
    return mod.build_pages(ROOT, 'WORKTREE')


def _doc_pages():
    return {('Home' if os.path.basename(f) == 'README.md' else os.path.basename(f)[:-3]) for f in glob.glob(os.path.join(DOCS, '*.md'))}


# ---------- 正文转换 ----------

def test_convert_rewrites_images_relative_links_and_parent_links(mod):
    # 常量写死期望值：2026-12-18 线上 20 张图 404 就是这个目录写错（docs/ 而不是 docs/assets/），下面的断言若用 mod.RAW 就成了自己验自己
    assert mod.RAW == 'https://raw.githubusercontent.com/FinHackCN/finhack/main/docs/assets/'
    assert mod.BLOB == 'https://github.com/FinHackCN/finhack/blob/main/'
    src = ('![截图](assets/dashboard.png)\n<img src="assets/home.png" width="600">\n'
           '见[安装](安装.md)与[常见问题](常见问题.md#怎么定位问题)、[页内](#转换规则)、[站点](https://finhackcn.github.io/finhack/)、'
           '[变更](../CHANGELOG.md)、[示例](assets/demo.py)\n')
    out = mod.convert(src)
    assert f'![截图]({mod.RAW}dashboard.png)' in out                         # 图片 → main 的 raw 链接
    assert f'<img src="{mod.RAW}home.png"' in out                            # <img> 写法也一样
    assert f'](https://github.com/FinHackCN/finhack/wiki/%E5%AE%89%E8%A3%85)' in out          # 相对 .md → wiki 页
    assert f'](https://github.com/FinHackCN/finhack/wiki/%E5%B8%B8%E8%A7%81%E9%97%AE%E9%A2%98#怎么定位问题)' in out  # 锚点保留
    assert '](#转换规则)' in out and '](https://finhackcn.github.io/finhack/)' in out        # 页内锚点 / 绝对链接原样
    assert f']({mod.BLOB}CHANGELOG.md)' in out                               # 出目录 → 仓库 main 的 blob
    assert f']({mod.RAW}demo.py)' in out                                     # 非图片 assets → raw


# ---------- 页覆盖与侧边栏 ----------

def test_old_pages_become_redirects_to_pages_that_exist(mod, pages):
    for old, new in mod.OLD_PAGES.items():
        body = pages[old + '.md']
        assert body.startswith('# 这页已经搬家') and f'[{new}]({mod.wiki_link(new)})' in body, old


def test_every_doc_page_is_covered_and_sidebar_follows_nav(mod, pages):
    doc_pages = _doc_pages()
    assert doc_pages <= set(p[:-3] for p in pages), 'docs/ 里有页没被生成成 wiki 页'
    sidebar = pages['_Sidebar.md']
    linked = set(re.findall(r'^- \[[^\]]+\]\(([^)]+)\)$', sidebar, re.M))
    assert linked == doc_pages, '侧边栏（按 mkdocs nav 生成）与 docs/ 的页面集合不一致——新页要进 mkdocs.yml 的 nav'
    groups = [ln.strip('*') for ln in sidebar.split('\n') if ln.startswith('**')]
    assert len(groups) >= 1 and all(g for g in groups)


def test_nav_parser_reads_the_real_nav_and_rejects_what_it_cannot_read(mod):
    with open(MK, encoding='utf-8') as f:
        items = mod.parse_nav(f.read())
    files = [t for _, t in items if t]
    assert 'README.md' in files and len(files) == len(_doc_pages())
    assert any(t is None for _, t in items), 'nav 里应有分组'
    with pytest.raises(SystemExit):
        mod.parse_nav('nav:\n  - 目录: README.md\n  - 不是页面的东西\n')
    with pytest.raises(SystemExit):
        mod.parse_nav('nav:\n  - 目录: README.txt\n')


def test_no_relative_links_left_and_every_image_exists(mod, pages):
    bad, missing = mod.check_pages(pages, ROOT, 'WORKTREE', check_images=True)
    assert bad == [], '还有相对链接没转换（wiki 不认相对 .md / 相对图片）'
    assert missing == [], '图片不在 docs/assets/ 里——按完整路径核对，不能只比文件名'
    # 核对逻辑本身要能报错：一张不存在的图必须被列出来（否则上面的空列表没有意义）
    fake = {'x.md': '![a](' + mod.RAW + '__nope__.png)'}
    assert mod.check_pages(fake, ROOT, 'WORKTREE', check_images=True)[1] == ['__nope__.png']


def test_footer_points_at_the_workflow_and_script(pages):
    assert 'actions/workflows/wiki-sync.yml' in pages['_Footer.md'] and 'script/wiki_sync.py' in pages['_Footer.md']


# ---------- 命令行 ----------

def test_cli_writes_pages_and_dry_run_writes_nothing(mod, tmp_path):
    out = tmp_path / 'wiki'
    assert mod.main(['--wiki-dir', str(out), '--repo-dir', ROOT, '--ref', 'WORKTREE', '--check-images']) == 0
    written = sorted(p for p in os.listdir(out) if p.endswith('.md'))
    assert len(written) == len(_doc_pages()) + len(mod.OLD_PAGES) + 2          # 文档页 + 老页 + 侧边栏 + 页脚
    again = tmp_path / 'dry'
    again.mkdir()
    assert mod.main(['--wiki-dir', str(again), '--repo-dir', ROOT, '--ref', 'WORKTREE', '--dry-run']) == 0
    assert os.listdir(again) == [], '--dry-run 不能写文件'


# ---------- 工作流 ----------

def test_workflow_triggers_only_on_relevant_changes_and_is_pinned(wf):
    on = wf[True] if True in wf else wf['on']          # PyYAML 把裸键 on 读成布尔 True
    assert set(on['push']['branches']) == {'main'}
    assert set(on['push']['paths']) == {'docs/**', 'mkdocs.yml', 'script/wiki_sync.py', '.github/workflows/wiki-sync.yml'}
    assert 'workflow_dispatch' in on, '要能手动重跑（配好令牌之后不用重新推送）'
    assert wf['permissions'] == {'contents': 'read'}    # 只读主仓库；推 wiki 用单独的令牌
    assert wf['concurrency']['group'] == 'wiki-sync'
    uses = [s['uses'] for j in wf['jobs'].values() for s in j['steps'] if 'uses' in s]
    assert uses and all(re.search(r'@[0-9a-f]{40}$', u) for u in uses), uses     # 与 ci.yml / pages.yml 同款：钉 40 位提交哈希


def test_workflow_push_step_needs_the_secret_and_says_how_to_configure(wf):
    steps = wf['jobs']['sync']['steps']
    push = next(s for s in steps if s.get('if') and 'changed' in s['if'])
    assert 'secrets.WIKI_SYNC_TOKEN' in push['env']['WIKI_SYNC_TOKEN']
    run = push['run']
    assert 'WIKI_SYNC_TOKEN' in run and '::error' in run and 'exit 1' in run      # 没配令牌就明确失败，不假装同步成功
    assert 'x-access-token' in run and '.extraheader' in run and '@github.com' not in run   # 令牌不进 URL
    clone = next(s for s in steps if 'git clone' in s.get('run', ''))
    assert clone['run'].strip().startswith('git clone "https://github.com/${{ github.repository }}.wiki.git"')


# ---------- 文档里写明了同步方式 ----------

def test_docs_standard_page_describes_wiki_sync():
    with open(os.path.join(DOCS, '文档规范.md'), encoding='utf-8') as f:
        text = f.read()
    assert 'wiki-sync.yml' in text and 'script/wiki_sync.py' in text and 'WIKI_SYNC_TOKEN' in text
