# -*- coding: utf-8 -*-
"""release 工作流的守卫（2026-12-24，发 0.1.0 时加）：推 v* tag → 用 Actions 自带的令牌建 Release 并上传演示数据包。
工作流只能静态核对（真跑在 GitHub runner 上，tag 推上去才会触发）。"""
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows', 'release.yml')
NOTES = os.path.join(ROOT, '.github', 'release-notes')
SHA = re.compile(r'^[0-9a-f]{40}$')


@pytest.fixture(scope='module')
def wf():
    yaml = pytest.importorskip('yaml')
    return yaml.safe_load(open(WF, encoding='utf-8'))


class TestReleaseWorkflow:
    def test_triggers_only_on_version_tags(self, wf):
        trig = wf.get(True, wf.get('on'))            # PyYAML 把 on: 解析成布尔键 True
        assert set(trig) == {'push'} and trig['push']['tags'] == ['v*']
        assert 'branches' not in trig['push'], '推分支不能触发发版'

    def test_single_job_with_contents_write_and_no_allowed_failures(self, wf):
        assert set(wf['jobs']) == {'release'}
        assert wf['permissions'] == {'contents': 'write'}, '建 Release、传附件要 contents 写权限；别多给'
        job = wf['jobs']['release']
        assert not job.get('continue-on-error')
        steps = job['steps']
        assert all(not s.get('continue-on-error') for s in steps)

    def test_actions_are_pinned_to_a_sha_and_do_not_persist_credentials(self, wf):
        uses = [s['uses'] for s in wf['jobs']['release']['steps'] if 'uses' in s]
        assert uses and all(SHA.match(u.split('@')[1]) for u in uses), uses
        checkout = next(s for s in wf['jobs']['release']['steps'] if 'uses' in s)
        assert checkout['with']['persist-credentials'] is False, '建完 Release 别把令牌留在 runner 的 git 配置里'

    def test_creates_release_and_uploads_the_demo_package(self, wf):
        text = '\n'.join(s.get('run', '') for s in wf['jobs']['release']['steps'])
        assert 'gh release create "$TAG" --verify-tag' in text and 'gh release upload "$TAG"' in text
        assert '.github/release-notes/${TAG}.md' in text and '--generate-notes' in text     # 没写说明文件时退回自动生成
        assert 'gh release view "$TAG"' in text and 'gh release edit "$TAG"' in text          # 同一个 tag 重推：覆盖而不是报「已存在」
        assert 'gh release edit "$TAG" --draft=false' in text                             # 删了 tag 再推：原 Release 被降成草稿，要重新发布
        assert 'examples/demo-data/finhack-demo-cn_stock-2019-2025.tar.gz.sha256' in text    # 附件带校验值
        assert '${{ github.token }}' in open(WF, encoding='utf-8').read() and 'secrets.' not in text, '用 Actions 自带的令牌，不依赖仓库 secret'


class TestReleaseNotes:
    def test_current_version_has_release_notes(self):
        import finhack
        path = os.path.join(NOTES, 'v%s.md' % finhack.__version__)
        assert os.path.isfile(path), '发版要写 %s（Release 页面上显示的说明）' % path
        text = open(path, encoding='utf-8').read()
        assert text.count('```') % 2 == 0 and len(text) > 200
        assert not re.search(r'__[A-Z_]+__|TODO|TBD', text), '说明里还有占位符'
        assert re.search(r'finhack %s' % re.escape(finhack.__version__), text), '安装步骤里的 finhack --version 示例要是当前版本号'

    def test_every_notes_file_matches_a_version_tag_scheme(self):
        for fn in os.listdir(NOTES):
            assert re.match(r'^v\d+\.\d+\.\d+(\.[a-z0-9]+)?\.md$', fn), fn
