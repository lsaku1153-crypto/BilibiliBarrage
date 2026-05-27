"""
Jieba 中文分词 + 词性标注模块
对应 BRD NLP 管线 Step 2-3: 精确模式分词 + 词性标注
"""
import jieba
import jieba.posseg as pseg
from config import CUSTOM_JIEBA_WORDS


class Segmenter:
    """中文分词器, 支持自定义词典和词性标注"""

    def __init__(self):
        self._init_custom_dict()

    def _init_custom_dict(self):
        """加载B站自定义词典"""
        for word, freq in CUSTOM_JIEBA_WORDS:
            jieba.add_word(word, freq)

    def segment(self, text: str):
        """
        对文本执行精确模式分词 + 词性标注
        Returns:
            words: 分词列表
            pos_tags: 对应的词性标签列表
        """
        if not text:
            return [], []

        # 精确模式分词 (默认模式)
        words = jieba.lcut(text)

        # 词性标注
        pos_pairs = pseg.lcut(text)
        pos_dict = {pair.word: pair.flag for pair in pos_pairs}

        # 确保每个词都有词性标签
        pos_tags = [pos_dict.get(w, 'x') for w in words]

        return words, pos_tags

    @staticmethod
    def is_content_word(pos_tag: str) -> bool:
        """
        判断是否为内容词 (名词、动词、形容词)
        用于关键词提取前的内容词过滤
        """
        if not pos_tag:
            return False
        # 保留: 名词(n*), 动词(v*), 形容词(a*), 成语(i*), 简略词(j*)
        valid_prefixes = {'n', 'v', 'a', 'i', 'j'}
        return pos_tag[:1] in valid_prefixes
