#!/usr/bin/env python3
"""lean-cli 离线 init 包装器：跳过 QuantConnect API 凭证校验（本地回测无需 QC 账号）。

坑链（三次迭代）：
1. lean init 强制 validate_credentials 联网认证 + organization 查询走 QC API。
2. `import lean.commands.init as m` 拿到的是 LeanCommand 实例（模块名被
   click 装饰后的同名变量遮蔽），属性赋值进不了真模块——
   必须 patch sys.modules['lean.commands.init']。
3. init.py 的 validate_credentials 是 from-import 绑定，patch 模块属性即可。
"""
import importlib
import json
import sys
from pathlib import Path

# ① 预置占位凭证（避免 prompt）
cred_dir = Path.home() / '.lean'
cred_dir.mkdir(exist_ok=True)
cred_file = cred_dir / 'credentials'
if not cred_file.exists():
    cred_file.write_text(json.dumps({'user-id': '0', 'api-token': 'offline'}))

# ② patch 真模块（sys.modules 直取，绕过 click 同名遮蔽）
_init_mod = importlib.import_module('lean.commands.init')
_init_mod.validate_credentials = lambda user_id, api_token: None
_init_mod._get_organization_id = lambda u: ('offline-org-id', 'offline-org')
_login_mod = importlib.import_module('lean.commands.login')
_login_mod.validate_credentials = _init_mod.validate_credentials

init_cmd = _init_mod.init  # click.Command

if __name__ == '__main__':
    args = sys.argv[1:] or ['--organization', 'offline-org', '-l', 'python']
    sys.argv = ['lean'] + args
    init_cmd()
