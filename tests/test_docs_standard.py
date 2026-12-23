"""文档规范（docs/文档规范.md）的自动检查——「合入前必须满足」里能被机器判定的那几条。

【文档规范 2026-12-21】每页有「适用读者 / 前置」声明、只有一个一级标题、标题不超过三级、代码块都标了语言、
没有占位符残留、页间链接和图片都在、根目录必备文件齐全、Issue / PR 模板齐全、配置参考与模板一致。
（站点的构建与导航覆盖在 tests/test_pages_site.py；示例命令是否真能跑在 test_fresh_env.py / test_v19_oob_flow.py 等。）
"""
import glob
import importlib.util
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(ROOT, "docs")
README = "README.md"

# 已知占位符：目前没有（SECURITY.md 的私密报告渠道 2026-12-24 起指向仓库的「Report a vulnerability」，占位符已删）。
# 以后再出现确有理由暂留的占位符，按 {"文件": ["占位符原文"]} 登记——下面的测试会盯着它：处理掉了就必须从这里删掉。
KNOWN_PLACEHOLDERS = {}


def pages():
    return sorted(glob.glob(os.path.join(DOCS, "*.md")))


def outside_fences(text):
    """去掉围栏代码块里的内容（保留行数：围栏内的 # 注释不是标题、围栏里的 TODO 不算占位符）。"""
    out, inside = [], False
    for line in text.split("\n"):
        if line.startswith("```"):
            inside = not inside
            out.append("")
            continue
        out.append("" if inside else line)
    return "\n".join(out)


def read(rel):
    return open(os.path.join(ROOT, rel), encoding="utf-8").read()


def test_every_doc_page_states_its_reader_and_prerequisite():
    missing = []
    for p in pages():
        head = "\n".join(read(os.path.relpath(p, ROOT)).split("\n")[:6])
        if not re.search(r"^> \*\*适用读者\*\*：\S.+｜ \*\*前置\*\*：\S", head, re.M):
            missing.append(os.path.basename(p))
    assert missing == [], "这些页缺「> **适用读者**：… ｜ **前置**：…」声明：%s" % missing


def test_exactly_one_h1_and_headings_no_deeper_than_three():
    problems = []
    for p in pages():
        name = os.path.basename(p)
        body = outside_fences(read(os.path.relpath(p, ROOT)))
        h1 = re.findall(r"^# ", body, re.M)
        if len(h1) != 1:
            problems.append("%s 有 %d 个一级标题" % (name, len(h1)))
        if re.search(r"^#{4,} ", body, re.M):
            problems.append("%s 有四级及更深标题" % name)
    assert problems == [], problems


def test_code_fences_have_a_language():
    problems = []
    for p in pages():
        for lineno, info in _opening_fences(read(os.path.relpath(p, ROOT))):
            if not info:
                problems.append("%s:%d 的代码块没标语言（bash / python / text / ini …）" % (os.path.basename(p), lineno))
    assert problems == [], problems


def _opening_fences(text):
    out, inside = [], False
    for i, line in enumerate(text.split("\n"), 1):
        if line.startswith("```"):
            if not inside:
                out.append((i, line[3:].strip()))
            inside = not inside
    return out


def test_no_placeholders_left():
    pat = re.compile(r"TODO[（(：:]|FIXME|待补充|待完善|此处省略|<待|待填写")
    problems = []
    for p in pages():
        for i, line in enumerate(outside_fences(read(os.path.relpath(p, ROOT))).split("\n"), 1):
            if pat.search(line):
                problems.append("%s:%d %s" % (os.path.basename(p), i, line.strip()[:80]))
    assert problems == [], problems


def test_known_placeholder_in_security_md_is_still_there_and_still_the_only_one():
    """已知占位符清单必须与仓库现状一致：修好了就把 KNOWN_PLACEHOLDERS 里的那行删掉；新出现的会在这里红。"""
    for rel, allowed in KNOWN_PLACEHOLDERS.items():
        text = read(rel)
        for a in allowed:
            assert a in text, "%s 里的占位符「%s」已经处理掉了，请把它从 KNOWN_PLACEHOLDERS 里删掉" % (rel, a)
        pat = re.compile(r"TODO[（(：:]|FIXME|待补充|待完善")
        for i, line in enumerate(outside_fences(text).split("\n"), 1):
            if pat.search(line):
                assert any(a in line for a in allowed), "%s:%d 新出现占位符：%s" % (rel, i, line.strip()[:80])


def test_relative_links_and_images_resolve():
    problems = []
    for p in pages():
        text = outside_fences(read(os.path.relpath(p, ROOT)))
        text = re.sub(r"`[^`\n]*`", "", text)              # 行内代码里的方括号不是链接
        for m in re.finditer(r"!?\[[^\]]*\]\(([^)\s]+)", text):
            t = m.group(1)
            if re.match(r"^[a-z]+:", t) or t.startswith("#"):
                continue                                     # 站外链接与页内锚点另查
            target = os.path.normpath(os.path.join(os.path.dirname(p), t.split("#")[0]))
            if not os.path.exists(target):
                problems.append("%s 链接/图片不存在：%s" % (os.path.basename(p), t))
    assert problems == [], problems


def test_root_files_every_open_source_project_needs_are_present():
    required = [README, "LICENSE.txt", "CHANGELOG.md", "CONTRIBUTING.md", "CODE_OF_CONDUCT.md", "SECURITY.md", "SUPPORT.md"]
    missing = [f for f in required if not os.path.isfile(os.path.join(ROOT, f))]
    assert missing == [], "根目录缺：%s" % missing
    contrib = read("CONTRIBUTING.md")
    for f in ("SECURITY.md", "SUPPORT.md", "CODE_OF_CONDUCT.md"):
        assert f in contrib, "CONTRIBUTING.md 应链接到 %s" % f


def test_issue_and_pull_request_templates_exist():
    for rel in (".github/ISSUE_TEMPLATE/bug_report.md", ".github/ISSUE_TEMPLATE/feature_request.md",
                ".github/ISSUE_TEMPLATE/docs_issue.md", ".github/PULL_REQUEST_TEMPLATE.md"):
        assert os.path.isfile(os.path.join(ROOT, rel)), "缺 %s" % rel
    pr = read(".github/PULL_REQUEST_TEMPLATE.md")
    assert "CHANGELOG" in pr and "docs/" in pr, "PR 模板的检查项里要有「更新文档与 CHANGELOG」"


def test_readme_has_at_most_five_badges_and_links_docs_contributing_license():
    text = read(README)
    badges = re.findall(r"^\[!\[", text, re.M) + re.findall(r"^!\[", text, re.M)
    assert len(badges) <= 5, "README 徽章 %d 个（规范：不超过 5 个）" % len(badges)
    assert "https://finhackcn.github.io/finhack/" in text
    assert "CONTRIBUTING" in text and "SUPPORT.md" in text and "CODE_OF_CONDUCT.md" in text   # 贡献 / 求助 / 行为准则三个入口
    assert "## 项目许可" in text and "GPL" in text               # 许可证类型要写明（GPL-3.0，全文见 LICENSE.txt）


def test_config_reference_is_generated_from_the_current_template():
    spec = importlib.util.spec_from_file_location("gen_config_reference", os.path.join(ROOT, "script", "gen_config_reference.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    expected = mod.render()
    actual = read("docs/配置参考.md")
    assert actual == expected, (
        "docs/配置参考.md 与模板生成的结果不一致：模板配置改了就运行 `python script/gen_config_reference.py --write`，"
        "并把生成结果和模板改动放进同一个提交")


# ---------------------------------------------------------------------------
# 影像（S5.3）：docs/assets 里每个文件都被某页或 README 引用；单文件 ≤ 2 MB（录屏 GIF 拆段 / 限帧后的硬上限，
# 原来 demo-dashboard.gif 7.7 MB）；GIF 帧数 ≤ 400（体积失控的第一道闸）；文件名是英文 slug。
# ---------------------------------------------------------------------------
ASSETS = os.path.join(DOCS, "assets")
MAX_BYTES = 2 * 1024 * 1024
MAX_GIF_FRAMES = 400


def _gif_frames(path):
    n, size = 0, os.path.getsize(path)
    with open(path, 'rb') as f:
        data = f.read()
    i = 0
    while True:
        i = data.find(b'\x21\xf9\x04', i)          # Graphic Control Extension：每帧一个
        if i < 0:
            break
        n += 1
        i += 3
    return n


def test_assets_are_referenced_small_and_slugged():
    problems = []
    texts = [read(README)] + [read(os.path.relpath(p, ROOT)) for p in pages()]
    for name in sorted(os.listdir(ASSETS)):
        p = os.path.join(ASSETS, name)
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]*\.(png|gif|webm|jpg|jpeg|svg)", name):
            problems.append(f"assets 文件名不是英文 slug：{name}")
        if not any(name in t for t in texts):
            problems.append(f"assets 里没有页面引用：{name}")
        if os.path.getsize(p) > MAX_BYTES:
            problems.append(f"assets 文件超过 2 MB：{name}（{os.path.getsize(p) / 1048576:.2f} MB）")
        if name.endswith('.gif'):
            fr = _gif_frames(p)
            if fr > MAX_GIF_FRAMES:
                problems.append(f"GIF 帧数超过 {MAX_GIF_FRAMES}：{name}（{fr} 帧）")
    assert problems == [], problems


def test_recordings_cover_the_quickstart_steps():
    """快速开始的 8 步每一步都有一段终端录屏（S5.2：安装验证、建项目、demo init、采/放行情、factor、trainer、回测、模拟盘、check）。"""
    names = set(os.listdir(ASSETS))
    for slug in ('demo-install', 'demo-project', 'demo-demo-init', 'demo-factor', 'demo-trainer', 'demo-backtest', 'demo-paper', 'demo-check',
                 'web-dashboard', 'web-backtest-run'):
        assert any(n.startswith(slug + '.') for n in names), f'缺录屏 {slug}'
    quick = read('docs/快速开始.md')
    for slug in ('demo-install.gif', 'demo-project.gif', 'demo-demo-init.gif', 'demo-factor.gif', 'demo-trainer.gif', 'demo-backtest.gif', 'demo-paper.gif'):
        assert slug in quick, f'快速开始没有嵌入 {slug}'
