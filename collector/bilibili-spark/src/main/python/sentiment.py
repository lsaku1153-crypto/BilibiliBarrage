"""
SnowNLP 情感分析模块 — 三分类 (POSITIVE / NEUTRAL / NEGATIVE)
对应 BRD NLP 管线 Step 4: 情感三分类打分

SnowNLP 原生输出: 0.0 (负向) ~ 1.0 (正向)
本模块映射为三分类输出, 带概率评分
"""
from snownlp import SnowNLP
from config import SENTIMENT_POS_THRESHOLD, SENTIMENT_NEG_THRESHOLD


class SentimentAnalyzer:
    """基于 SnowNLP 的情感三分类器"""

    def __init__(self, pos_threshold=None, neg_threshold=None):
        self.pos_threshold = pos_threshold or SENTIMENT_POS_THRESHOLD
        self.neg_threshold = neg_threshold or SENTIMENT_NEG_THRESHOLD

    def analyze(self, text: str) -> dict:
        """
        分析文本情感
        Returns:
            {
                "label": "POSITIVE"|"NEUTRAL"|"NEGATIVE",
                "positive": 0.0~1.0 (正向概率),
                "neutral": 0.0~1.0 (中性概率),
                "negative": 0.0~1.0 (负向概率),
                "emotion": 情感子类别
            }
        """
        if not text or not text.strip():
            return self._empty_result()

        try:
            s = SnowNLP(text)
            polarity = s.sentiments  # 0.0 ~ 1.0
        except Exception:
            return self._empty_result()

        # 三分类映射
        if polarity >= self.pos_threshold:
            label = "POSITIVE"
            pos_score = polarity
            neg_score = max(0.0, 1.0 - polarity - 0.1)
            neu_score = max(0.0, 1.0 - pos_score - neg_score)
        elif polarity <= self.neg_threshold:
            label = "NEGATIVE"
            neg_score = 1.0 - polarity
            pos_score = max(0.0, polarity - 0.1)
            neu_score = max(0.0, 1.0 - pos_score - neg_score)
        else:
            label = "NEUTRAL"
            neu_score = 0.7
            pos_score = polarity * 0.3
            neg_score = (1.0 - polarity) * 0.3

        # 归一化确保和为1
        total = pos_score + neu_score + neg_score
        if total > 0:
            pos_score /= total
            neu_score /= total
            neg_score /= total

        emotion = self._map_emotion(label, polarity)

        return {
            "label": label,
            "positive": round(pos_score, 4),
            "neutral": round(neu_score, 4),
            "negative": round(neg_score, 4),
            "emotion": emotion
        }

    def _map_emotion(self, label: str, polarity: float) -> str:
        """情感标签映射到具体情感类别"""
        if label == "POSITIVE":
            if polarity > 0.9:
                return "赞赏"
            elif polarity > 0.75:
                return "喜欢"
            else:
                return "认可"
        elif label == "NEGATIVE":
            if polarity < 0.1:
                return "愤怒"
            elif polarity < 0.25:
                return "厌恶"
            else:
                return "失望"
        else:
            return "中性"

    @staticmethod
    def _empty_result() -> dict:
        return {
            "label": "NEUTRAL",
            "positive": 0.0,
            "neutral": 1.0,
            "negative": 0.0,
            "emotion": "无情感"
        }
