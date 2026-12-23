# -*- coding: utf-8 -*-
"""CHANGELOG.md 文件头的「版本索引」表不能与正文漂移（2026-12-24，方案 B：工程日志不动 + 版本索引）。

索引表回答「某个版本改了什么」：版本行写明发布日期、含哪些批次（本文件的条目名）、用户向说明在哪个文件；
最上面一行固定是「未发布（main）」。本文件守四件事：
  ① 「批次」一列里用反引号写的名字必须是本文件真实存在的条目标题（`## <名字> — 日期…`）；
  ② 版本行之上的条目（也就是还没进任何版本的）必须全部列在「未发布」行里——新写了条目忘了登记，这里红；
  ③ 「用户向说明」一列里的站内链接必须是存在的文件（Release 页显示的就是 `.github/release-notes/<tag>.md`）；
  ④ 每行四列、表头固定、第一行是「未发布」。"""
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHANGELOG = os.path.join(ROOT, 'CHANGELOG.md')
INDEX_HEADING = '## 版本索引'
HEADER = ['版本', '发布日期', '含本文件的条目（批次）', '用户向说明']


def _load():
    return open(CHANGELOG, encoding='utf-8').read().split('\n')


def _index_rows(lines):
    assert INDEX_HEADING in lines, 'CHANGELOG.md 文件头缺「## 版本索引」'
    start = lines.index(INDEX_HEADING)
    rows = []
    for ln in lines[start + 1:]:
        if ln.startswith('## ') or ln.startswith('---'):
            break
        if not ln.startswith('|'):
            continue
        cells = [c.strip() for c in ln.strip().strip('|').split('|')]
        rows.append(cells)
    return rows


def _entries(lines):
    """[(行号, 条目名)]：条目名 = 标题里「 — 」之前的部分（去掉「· 第 N 批」这类后缀前的名字保留原样）。"""
    out = []
    for i, ln in enumerate(lines):
        if ln.startswith('## ') and ln != INDEX_HEADING:
            title = ln[3:].strip()
            name = title.split(' — ')[0].strip()
            out.append((i, name))
    return out


def _batch_names(cell):
    return re.findall(r'`([^`]+)`', cell)


def _matches(entry_name, batch):
    return entry_name == batch or entry_name.startswith(batch + ' · ')


def test_table_shape():
    rows = _index_rows(_load())
    assert rows and rows[0] == HEADER, rows[:1]
    assert all(re.fullmatch(r':?-{3,}:?', c) for c in rows[1]), rows[1]
    assert len(rows) >= 3, '至少要有「未发布」行和一个版本行'
    for r in rows[2:]:
        assert len(r) == 4, r
    assert rows[2][0].startswith('未发布'), '第一行数据必须是「未发布」：%s' % rows[2][0]


def test_every_listed_batch_is_a_real_entry():
    lines = _load()
    names = [n for _, n in _entries(lines)]
    for r in _index_rows(lines)[2:]:
        for b in _batch_names(r[2]):
            assert any(_matches(n, b) for n in names), '索引里的批次「%s」在正文里没有对应条目（## %s — …）' % (b, b)


def test_entries_above_the_oldest_listed_version_are_all_in_unreleased():
    """版本行按文件顺序各有一个「锚点」批次；锚点之上、上一个锚点之下的条目属于该版本；最上面一个锚点之上的条目必须都登记在「未发布」行。"""
    lines = _load()
    entries = _entries(lines)
    rows = _index_rows(lines)[2:]
    anchors = []       # (行号, 版本名)
    for r in rows[1:]:
        bs = _batch_names(r[2])
        hits = [(i, n) for i, n in entries for b in bs if _matches(n, b)]
        assert hits, '版本行「%s」的批次 %s 在正文里找不到' % (r[0], bs)
        anchors.append((min(i for i, _ in hits), r[0]))
    top_anchor = min(i for i, _ in anchors)
    above = [n for i, n in entries if i < top_anchor]
    unreleased = set(_batch_names(rows[0][2]))
    missing = [n for n in above if not any(_matches(n, b) for b in unreleased)]
    assert missing == [], '这些条目还没进任何版本，却没登记在「未发布」行：%s' % missing


def test_release_notes_links_resolve():
    lines = _load()
    for r in _index_rows(lines)[2:]:
        for target in re.findall(r'\]\(([^)\s]+)\)', r[3]):
            if re.match(r'^[a-z]+:', target):
                continue
            p = os.path.normpath(os.path.join(ROOT, target.split('#')[0]))
            assert os.path.exists(p), '「%s」的用户向说明指向不存在的文件：%s' % (r[0], target)


def test_released_versions_point_at_existing_tags_in_release_notes():
    """守卫（不联网）：已发布版本行的说明文件名 = <tag>.md，且文件里的版本号与 tag 一致。"""
    lines = _load()
    for r in _index_rows(lines)[2:]:
        if r[0].startswith('未发布'):
            continue
        m = re.search(r'`(v[0-9][^`]*)`', r[0])
        assert m, '版本行要写成 [`vX.Y.Z`](Release 页链接)：%s' % r[0]
        tag = m.group(1)
        notes = os.path.join(ROOT, '.github', 'release-notes', tag + '.md')
        assert os.path.exists(notes), '缺 %s' % notes
        text = open(notes, encoding='utf-8').read()
        assert tag.lstrip('v') in text, '%s 里没出现版本号 %s' % (notes, tag.lstrip('v'))
