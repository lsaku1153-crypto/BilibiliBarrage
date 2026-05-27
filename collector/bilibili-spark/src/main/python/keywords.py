"""
关键词提取模块
对应 BRD NLP 管线 Step 6: TF近似 + TextRank 组合提取 Top 3 关键词
"""
from collections import Counter
import jieba.analyse
from config import TOP_KEYWORDS_K


class KeywordExtractor:
    """组合 TF 和 TextRank 的关键词提取器"""

    def __init__(self, top_k=None):
        self.top_k = top_k or TOP_KEYWORDS_K

    def extract(self, words: list, pos_tags: list, top_k: int = None) -> list:
        """
        从分词结果中提取关键词
        策略: 合并 TF 和 TextRank 结果, 优先取两者共同词, 其次 TF, 最后 TR
        Args:
            words: 分词列表
            pos_tags: 词性标签列表
            top_k: 返回关键词数量
        Returns:
            关键词列表
        """
        k = top_k or self.top_k
        if not words:
            return []

        # 内容词过滤 (保留名词、动词、形容词)
        content_words = self._filter_content_words(words, pos_tags)
        if not content_words:
            # 若无内容词, 使用长度>=2的词
            content_words = [w for w in words if len(w) >= 2]
        if not content_words:
            return []

        # 方法1: TF (词频) - 候选数取 k*2 供合并用
        tf_counter = Counter(content_words)
        tf_top = [w for w, _ in tf_counter.most_common(k * 2)]

        # 方法2: TextRank
        text = " ".join(words)
        try:
            textrank_keywords = jieba.analyse.textrank(
                text, topK=k * 2, withWeight=False
            )
        except Exception:
            textrank_keywords = []

        # 合并策略: 共同词 > TF > TextRank
        merged = []

        # Round 1: 同时出现在 TF 和 TextRank 中的词
        for w in tf_top:
            if w in textrank_keywords:
                merged.append(w)
            if len(merged) >= k:
                return merged[:k]

        # Round 2: 仅 TF 中出现的词
        for w in tf_top:
            if w not in merged:
                merged.append(w)
            if len(merged) >= k:
                return merged[:k]

        # Round 3: 仅 TextRank 中出现的词
        for w in textrank_keywords:
            if w not in merged:
                merged.append(w)
            if len(merged) >= k:
                return merged[:k]

        return merged[:k]

    @staticmethod
    def _filter_content_words(words: list, pos_tags: list) -> list:
        """保留内容词 (名词n*, 动词v*, 形容词a*, 成语i*)"""
        valid_prefixes = {'n', 'v', 'a', 'i'}
        result = []
        for w, p in zip(words, pos_tags):
            if p and p[:1] in valid_prefixes and len(w) >= 2:
                result.append(w)
        return result
