from finhack.library.config import Config
try:
    from runtime.constant import *          # noqa: F401,F403 —— 项目内正常路径（项目自己的运行期常量）
except ImportError:                         # 【全面测试 D5】项目外 import（装好包直接 import / 单测 / Notebook）不该在这里就崩
    from finhack.library.runtime_paths import LazyProjectValue
    BASE_DIR = LazyProjectValue('BASE_DIR')  # 第一次被当路径用时才解析；没有项目 → 清晰报错，不落到 'None/…'
from openai import OpenAI
import os

class AI:
    def load_prompt(prompt_name):
        path=f"{BASE_DIR}/prompt/{prompt_name}"
        if os.path.exists(path):
            with open(path, 'r', encoding='utf-8') as file:
                return file.read()
        return ""
        
    def ChatGPT(prompt,model=""):
        cfgAI=Config.get_config('ai','chatgpt')
        
        if model=="":
            model=cfgAI['model']
        
        client = OpenAI(
            base_url=cfgAI['base_url'],
            api_key=cfgAI['api_key'],
            max_retries=int(cfgAI['max_retries'])
        )
        
        chat_completion = client.chat.completions.create(
            messages=[
                {
                    "role": "user",
                    "content": prompt,
                }
            ],
            model=model
        )
        return chat_completion.choices[0].message.content 


    def Kimi(prompt,model=""):
        cfgAI=Config.get_config('ai','kimi')
        
        if model=="":
            model=cfgAI['model']
        
        client = OpenAI(
            base_url=cfgAI['base_url'],
            api_key=cfgAI['api_key'],
            max_retries=int(cfgAI['max_retries'])
        )
        
        chat_completion = client.chat.completions.create(
            messages=[
                {
                    "role": "user",
                    "content": prompt,
                }
            ],
            model=model
        )
        return chat_completion.choices[0].message.content 