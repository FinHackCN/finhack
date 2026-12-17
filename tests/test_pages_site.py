# -*- coding: utf-8 -*-
"""GitHub Pages 文档站（2026-12-17）：.github/workflows/pages.yml + mkdocs.yml + requirements-docs.txt 三件配套，守它们不漂移。

站点源就是 docs/（不改任何一篇文档），每次推送到 main（改了 docs/ 时）由 mkdocs-material 构建并部署。
仓库设置里 Pages 的 Source 选「GitHub Actions」之后才真正发布（一次性、管理员在网页上做）。
这些测试零网络：只读仓库里的文件。"""
import glob
import os
import re

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows', 'pages.yml')
MK = os.path.join(ROOT, 'mkdocs.yml')
REQ = os.path.join(ROOT, 'requirements-docs.txt')
DOCS = os.path.join(ROOT, 'docs')


def _docs_pages():
    return {os.path.basename(f) for f in glob.glob(os.path.join(DOCS, '*.md'))}


@pytest.fixture(scope='module')
def wf():
    with open(WF, encoding='utf-8') as f:
        return yaml.safe_load(f)


@pytest.fixture(scope='module')
def mk():
    # mkdocs.yml 里有 !!python/name: 标签（emoji 索引），safe_load 不认——用 BaseLoader（全部按字符串读，够做结构断言）
    with open(MK, encoding='utf-8') as f:
        return yaml.load(f, Loader=yaml.BaseLoader)


def test_workflow_parses_and_triggers_only_on_main_docs_changes(wf):
    on = wf[True] if True in wf else wf['on']                      # yaml 把 on 解析成 True
    assert set(on) == {'push', 'workflow_dispatch'}
    assert on['push']['branches'] == ['main']
    assert set(on['push']['paths']) == {'docs/**', 'mkdocs.yml', '.github/workflows/pages.yml'}
    assert wf['permissions'] == {'contents': 'read', 'pages': 'write', 'id-token': 'write'}   # 最小权限：只给部署用的两个


def test_actions_are_pinned_to_a_sha(wf):
    uses = [s['uses'] for j in wf['jobs'].values() for s in j['steps'] if 'uses' in s]
    assert uses and all(re.search(r'@[0-9a-f]{40}$', u) for u in uses), uses     # 与 ci.yml 同款：钉 40 位提交哈希（yaml 解析后注释不在 uses 里）


def test_build_is_strict_and_deploy_needs_build(wf):
    build, deploy = wf['jobs']['build'], wf['jobs']['deploy']
    assert any('mkdocs build --strict' in s.get('run', '') for s in build['steps'])   # 悬空内链直接失败，不部署坏站
    assert deploy['needs'] == 'build' and deploy['environment']['name'] == 'github-pages'


def test_mkdocs_site_points_at_the_repo_and_pages_url(mk):
    assert mk['site_url'] == 'https://finhackcn.github.io/finhack/'
    assert mk['repo_url'] == 'https://github.com/FinHackCN/finhack'
    assert mk['theme']['name'] == 'material' and mk['theme']['language'] == 'zh'
    assert 'offline' in mk['plugins']                                  # 离线包：没网也能读


def test_nav_covers_every_doc_page_exactly_once(mk):
    listed = []

    def walk(items):
        for it in items:
            if isinstance(it, dict):                      # {章节名: [子页…]} 或 {页名: 文件.md}
                for v in it.values():
                    walk(v) if isinstance(v, list) else listed.append(v)
            elif isinstance(it, str):
                listed.append(it)

    walk(mk['nav'])
    assert sorted(listed) == sorted(_docs_pages()), set(_docs_pages()) ^ set(listed)


def test_mkdocs_uses_the_docs_directory_unchanged(mk):
    assert mk['docs_dir'] == 'docs' if 'docs_dir' in mk else True                 # 缺省 = docs/
    for f in glob.glob(os.path.join(DOCS, '*.md')):
        s = open(f, encoding='utf-8').read()
        # 出目录的相对链接（../x.md）mkdocs --strict 不认：文档里只能是指向 GitHub 的绝对链接
        assert not re.search(r'\]\(\.\./[^)]+\)', s), f
        # 图片仍是相对的 assets/（mkdocs 原生支持，站点里跟着复制）
        for m in re.finditer(r'!\[[^\]]*\]\((assets/[^)]+)\)', s):
            assert os.path.exists(os.path.join(DOCS, m.group(1))), (f, m.group(1))


def test_requirements_docs_pins_the_build_stack():
    reqs = {l.strip() for l in open(REQ, encoding='utf-8') if l.strip() and not l.startswith('#')}
    assert {'mkdocs==1.6.1', 'mkdocs-material==9.7.7', 'pymdown-extensions==12.3'} <= reqs
    wf_text = open(WF, encoding='utf-8').read()
    assert 'pip install -r requirements-docs.txt' in wf_text                 # 工作流装的就是这份清单


def test_readme_points_readers_to_the_docs_site():
    text = open(os.path.join(ROOT, 'README.md'), encoding='utf-8').read()
    assert 'https://finhackcn.github.io/finhack/' in text                   # 用户在仓库首页就能点到文档站
