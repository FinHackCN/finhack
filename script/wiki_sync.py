#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""仓库 docs/ → GitHub wiki 同步。

wiki 是独立的 git 仓库（<仓库>.wiki.git），不会跟着 main 分支自动变，所以要用这个脚本把 docs/ 的每一页转成 wiki 页。
.github/workflows/wiki-sync.yml 在每次推送到 main（改了 docs/、mkdocs.yml、本文件或它自己）时自动跑一遍；
要手动同步（比如自动同步没跑成）：先克隆 wiki，再执行本脚本，最后提交并推送：

    git clone https://github.com/FinHackCN/finhack.wiki.git /tmp/fh-wiki
    python script/wiki_sync.py --wiki-dir /tmp/fh-wiki --repo-dir . --check-images
    (cd /tmp/fh-wiki && git add -A && git commit -m "同步文档" && git push)

转换规则（只读已提交的内容——默认 git show HEAD:，不读工作区，别的会话 / 你自己没提交的改动不会被带进 wiki）：
  - 页名 = docs/ 的文件名（README.md → Home）；正文原样，只改链接；
  - 图片 `assets/x.png` → raw 链接指向 main 的 docs/assets/（wiki 不托管仓库图片；跟 main 同步，不会出现过时截图）；
  - 相对链接 `X.md` → wiki 页链接；`../CHANGELOG.md` 这类出目录的 → 仓库 main 的 blob 链接；`#锚点`、http(s) 绝对链接原样；
  - 2023 年的老页名（「1、快速入门」…「B、高级用法」）保留为跳转页（README 的 homepage 指向其中一页，不能删）；
  - 侧边栏按 mkdocs.yml 的 nav 生成（站点与 wiki 的目录一致）；
  - 只新增 / 覆盖，不删页（wiki 里多出来的页要手工 git rm）。

退出码：0 = 写出（或 --dry-run 只报告）且自检通过；1 = 还有相对链接没转换，或 --check-images 发现图片在目标提交里不存在。
用法：
  python script/wiki_sync.py --wiki-dir <wiki 克隆目录> [--repo-dir <仓库根，默认当前目录>] [--ref HEAD|WORKTREE] [--dry-run] [--check-images]
"""
import argparse
import os
import re
import subprocess
import sys
import urllib.parse

REPO = 'FinHackCN/finhack'
WIKI_URL = f'https://github.com/{REPO}/wiki/'
RAW = f'https://raw.githubusercontent.com/{REPO}/main/docs/assets/'
BLOB = f'https://github.com/{REPO}/blob/main/'

OLD_PAGES = {  # 2023 年的 wiki 老页 → 现在的页
    '1、快速入门': '安装', '2、文件结构': '架构与扩展', '3、执行过程': '架构与扩展', '4、数据采集': '数据采集',
    '5、因子工程': '因子', '6、机器学习': '模型训练', '7、策略编写': '回测与策略', '8、回溯测试': '回测与策略',
    '9、实盘接入': '模拟盘与实盘', 'A、接口文档': '命令行参考', 'B、高级用法': '架构与扩展',
}

FOOTER = (f'文档源码在仓库 [docs/](https://github.com/{REPO}/tree/main/docs)；这里是它的同步副本：'
          f'文档变更推送到 main 后由 [GitHub Actions](https://github.com/{REPO}/actions/workflows/wiki-sync.yml) 自动同步'
          f'（脚本 [`script/wiki_sync.py`](https://github.com/{REPO}/blob/main/script/wiki_sync.py)）。'
          f'发现错误请到仓库提 [Issue](https://github.com/{REPO}/issues)。\n')


# ---------- 读已提交的内容 ----------

def _git(repo_dir, *args):
    r = subprocess.run(['git', '-C', repo_dir, '-c', 'core.quotepath=false'] + list(args), capture_output=True)
    if r.returncode != 0:
        raise SystemExit(f'git {" ".join(args)} 失败（{repo_dir}）：{r.stderr.decode("utf-8", "replace")[:200]}')
    return r.stdout


def read_file(repo_dir, ref, path):
    """ref=WORKTREE 读工作区文件；否则 git show ref:path。"""
    if ref == 'WORKTREE':
        with open(os.path.join(repo_dir, path), encoding='utf-8') as f:
            return f.read()
    return _git(repo_dir, 'show', f'{ref}:{path}').decode('utf-8')


def list_docs(repo_dir, ref):
    """docs/ 顶层的 .md 路径列表（不递归：mkdocs 的页面都在顶层，assets/ 是图片）。"""
    if ref == 'WORKTREE':
        return sorted(f'docs/{f}' for f in os.listdir(os.path.join(repo_dir, 'docs')) if f.endswith('.md'))
    out = _git(repo_dir, 'ls-tree', '--name-only', ref, 'docs/').decode('utf-8')
    return sorted(p for p in out.split('\n') if p.endswith('.md'))


def has_file(repo_dir, ref, path):
    if ref == 'WORKTREE':
        return os.path.isfile(os.path.join(repo_dir, path))
    return subprocess.run(['git', '-C', repo_dir, 'cat-file', '-e', f'{ref}:{path}'], capture_output=True).returncode == 0


# ---------- 正文转换 ----------

def wiki_link(name):
    return WIKI_URL + urllib.parse.quote(name.replace(' ', '-'))


def convert(text):
    # 1) 图片：assets/x → raw（main 分支）；![alt](assets/x.png) 与 <img src="assets/..."> 两种写法
    text = re.sub(r'(src=["\'])assets/', lambda m: m.group(1) + RAW, text)
    text = re.sub(r'!\[([^\]]*)\]\(assets/([^)]+)\)', lambda m: f'![{m.group(1)}]({RAW}{m.group(2)})', text)
    # 2) 普通相对链接：(X.md) → wiki 页；(#锚点) 保留；已是绝对链接的原样（绝不能当 wiki 页名）
    def rel(m):
        target = m.group(1)
        if target.startswith('#') or target.startswith('http'):
            return m.group(0)
        if target.startswith('../'):
            return f']({BLOB}{target[3:]})'
        name, _, anchor = target.partition('#')
        if name.endswith('.md'):
            name = name[:-3]
        return f']({wiki_link(name)}' + (f'#{anchor}' if anchor else '') + ')'
    text = re.sub(r'\]\((?!https?://)([^)\s]+\.md(?:#[^)\s]*)?)\)', rel, text)
    # 3) 非图片的 assets/ 链接（如下载示例文件）→ raw
    text = re.sub(r'\]\(assets/([^)]+)\)', lambda m: f']({RAW}{m.group(1)})', text)
    return text


# ---------- 侧边栏：按 mkdocs.yml 的 nav ----------

def parse_nav(mkdocs_text):
    """只认两种条目：`- 标题: 文件.md` 与 `- 组名:`（组内的条目缩进更深）。返回 [(标题, 文件 or None)]，顺序与 nav 一致。
    不依赖 PyYAML——mkdocs.yml 里有 !!python/name: 标签，safe_load 读不了整份文件；看不懂的行直接报错（workflow 会红，不会悄悄漏页）。"""
    m = re.search(r'^nav:\n((?:[ \t]+.*\n|\n)+)', mkdocs_text, re.M)
    if not m:
        raise SystemExit('mkdocs.yml 里没找到 nav 段')
    items = []
    for line in m.group(1).split('\n'):
        if not line.strip():
            continue
        item = re.match(r'^\s*-\s+(.*)$', line)
        if not item:
            raise SystemExit(f'nav 段有看不懂的行：{line!r}')
        title, sep, target = item.group(1).partition(':')
        target = target.strip().strip('"\'')
        if not sep:
            raise SystemExit(f'nav 段有看不懂的条目（既不是「标题: 文件」也不是「组名:」）：{line!r}')
        if target and not target.endswith('.md'):
            raise SystemExit(f'nav 指向的不是 .md：{title!r} → {target!r}')
        items.append((title.strip(), target or None))
    return items


def page_of(fname):
    return 'Home' if fname == 'README.md' else fname[:-3]


def build_sidebar(mkdocs_text):
    lines = []
    for title, target in parse_nav(mkdocs_text):
        if target is None:
            lines += ['', f'**{title}**']
            continue
        page = page_of(target)
        if ' ' in page:
            raise SystemExit(f'页名含空格，wiki 链接要转义：{page!r}')
        lines.append(f'- [{title}]({page})')
    return '\n'.join(lines) + '\n'


# ---------- 整体生成与自检 ----------

def build_pages(repo_dir, ref='HEAD'):
    pages = {}
    for path in list_docs(repo_dir, ref):
        fname = os.path.basename(path)
        pages[page_of(fname) + '.md'] = convert(read_file(repo_dir, ref, path))
    for old, new in OLD_PAGES.items():
        pages[old + '.md'] = (f'# 这页已经搬家\n\n文档在 2026-12 按当前代码重写，本页的内容现在在 [{new}]({wiki_link(new)})'
                              f'（全部文档见 [目录]({wiki_link("Home")})）。\n')
    pages['_Sidebar.md'] = build_sidebar(read_file(repo_dir, ref, 'mkdocs.yml'))
    pages['_Footer.md'] = FOOTER
    return pages


def check_pages(pages, repo_dir=None, ref='HEAD', check_images=False):
    """返回 (残留的相对链接, 目标提交里不存在的图片)。"""
    bad = []
    for name, body in pages.items():
        for m in re.finditer(r'!\[[^\]]*\]\((?!https?://)[^)]+\)', body):
            bad.append((name, m.group(0)[:60]))
        for m in re.finditer(r'\]\((?:\.\./)?[^)/:#]+\.md(?:#[^)]*)?\)', body):
            bad.append((name, m.group(0)[:60]))
    missing = []
    if check_images and repo_dir is not None:
        for relpath in sorted(set(m.group(1) for body in pages.values()
                                  for m in re.finditer(re.escape(RAW) + r'([^)\s"\']+)', body))):
            if not has_file(repo_dir, ref, 'docs/assets/' + relpath):
                missing.append(relpath)
    return bad, missing


def main(argv=None):
    ap = argparse.ArgumentParser(description='仓库 docs/ → GitHub wiki 同步（见文件头）')
    ap.add_argument('--wiki-dir', required=True, help='wiki 仓库的克隆目录')
    ap.add_argument('--repo-dir', default='.', help='finhack 仓库根目录（默认当前目录）')
    ap.add_argument('--ref', default='HEAD', help='读哪个已提交版本的 docs/（默认 HEAD；WORKTREE = 读工作区文件，只建议测试用）')
    ap.add_argument('--dry-run', action='store_true', help='只报告会新增 / 更新哪些页，不写文件')
    ap.add_argument('--check-images', action='store_true', help='顺带核对图片在目标提交的 docs/assets/ 里存在（不上网）')
    a = ap.parse_args(argv)
    pages = build_pages(a.repo_dir, a.ref)
    os.makedirs(a.wiki_dir, exist_ok=True)
    added, changed = [], []
    for name, body in pages.items():
        p = os.path.join(a.wiki_dir, name)
        old = open(p, encoding='utf-8').read() if os.path.exists(p) else None
        if old == body:
            continue
        (added if old is None else changed).append(name)
        if not a.dry_run:
            with open(p, 'w', encoding='utf-8') as fh:
                fh.write(body)
    extra = sorted(set(f for f in os.listdir(a.wiki_dir) if f.endswith('.md')) - set(pages))
    bad, missing = check_pages(pages, a.repo_dir if a.check_images else None, a.ref, a.check_images)
    print(f'wiki 页 {len(pages)} 个（来源 {a.repo_dir} @ {a.ref}）：新增 {len(added)}，更新 {len(changed)}，不变 {len(pages) - len(added) - len(changed)}')
    if added:
        print('  新增:', '、'.join(sorted(added)))
    if changed:
        print('  更新:', '、'.join(sorted(changed)))
    if extra:
        print('  wiki 里有、映射里没有的页（未动，删页要手工 git rm）:', '、'.join(extra))
    print('残留的相对链接:', bad if bad else '无')
    if a.check_images:
        print(f'图片 / assets 链接在 {a.ref} 里不存在的: {len(missing)} 个', missing if missing else '')
    if a.dry_run:
        print('（--dry-run：没有写任何文件）')
    return 1 if (bad or missing) else 0


if __name__ == '__main__':
    sys.exit(main())
