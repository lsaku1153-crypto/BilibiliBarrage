"""
攻击性言论检测模块
对应 BRD NLP 管线 Step 5: 关键词+规则+NLP情感阈值组合判断
"""
import re
from config import AGGRESSIVE_DICT, SENSITIVE_KEYWORDS
from cloud_sensitive import check_sensitive  # ???API??


class AggressionDetector:
    """攻击性/敏感言论检测器, 使用组合策略"""

    def __init__(self):
        # 构建关键词 -> 类别 反向索引
        self._keyword_index = {}
        for category, words in AGGRESSIVE_DICT.items():
            for w in words:
                self._keyword_index[w.lower()] = category

        # 敏感词索引
        self._sensitive_index = {}
        for category, words in SENSITIVE_KEYWORDS.items():
            for w in words:
                self._sensitive_index[w.lower()] = category

    def detect(self, text: str, words: list, sentiment_result: dict) -> tuple:
        """
        检测弹幕中的攻击性和敏感内容
        Returns:
            (is_aggressive: bool, categories: dict)
            categories = {
                "attack_categories": [...],
                "sensitive_categories": [...],
                "spam_suspect": bool
            }
        """
        is_aggressive = False
        attack_categories = []
        sensitive_categories = []
        spam_suspect = False

        text_lower = text.lower()

        # ---- 策略1: 关键词字典匹配 ----
        for keyword, category in self._keyword_index.items():
            if keyword in text_lower:
                if category not in attack_categories:
                    attack_categories.append(category)
                is_aggressive = True

        # ---- 策略2: 敏感词检测 ----
        for keyword, category in self._sensitive_index.items():
            if keyword and keyword in text_lower:
                if category not in sensitive_categories:
                    sensitive_categories.append(category)

                # ---- 策略2.5: 云端API敏感词检测 (本地未匹配时兜底) ----
        cloud_result = check_sensitive(text)
        if cloud_result:
            is_aggressive = True
            for cat in cloud_result.get("categories", []):
                if cat not in attack_categories:
                    attack_categories.append(cat)

# ---- 策略3: 负面情感 + 标点特征组合 ----
        if (sentiment_result["label"] == "NEGATIVE" and
            sentiment_result["negative"] > 0.7):
            # 检测咆哮体/质问体
            exclamation_count = text.count("！") + text.count("!")
            question_count = text.count("？") + text.count("?")
            if exclamation_count >= 3 or question_count >= 3:
                is_aggressive = True
                if "引战/嘲讽" not in attack_categories:
                    attack_categories.append("情绪激动")

        # ---- 策略4: 刷屏模式检测 ----
        # 纯符号/数字重复被视为垃圾弹幕嫌疑
        if self._is_spam_pattern(text, words):
            spam_suspect = True

        categories = {
            "attack": attack_categories,
            "sensitive": sensitive_categories,
            "spam_suspect": spam_suspect
        }

        return is_aggressive, categories

    def _is_spam_pattern(self, text: str, words: list) -> bool:
        """检测是否为垃圾刷屏弹幕"""
        # 超大字号感叹号/问号组合
        if re.match(r'^[？！!?]{3,}$', text.strip()):
            return True
        # 纯数字超过5位且无实际内容词
        if len(words) == 0 and re.match(r'^\d{5,}$', text.strip()):
            return True
        # 单一字符重复超过6次
        if re.match(r'^(.)\1{5,}$', text.strip()):
            return True
        return False
