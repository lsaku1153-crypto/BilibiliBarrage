"""
弹幕文本预处理模块
对应 BRD NLP 管线 Step 1: 全半角转换、去特殊字符、Emoji替换
"""
import re
import unicodedata


def full_to_half(text: str) -> str:
    """全角字符转半角 (字母、数字、符号)"""
    result = []
    for ch in text:
        code = ord(ch)
        # 全角ASCII区间 0xFF01-0xFF5E -> 半角 0x0021-0x007E
        if 0xFF01 <= code <= 0xFF5E:
            result.append(chr(code - 0xFEE0))
        elif code == 0x3000:  # 全角空格
            result.append(' ')
        else:
            result.append(ch)
    return ''.join(result)


def remove_urls(text: str) -> str:
    """去除URL链接"""
    return re.sub(r'https?://\S+|www\.\S+', '', text)


def remove_control_chars(text: str) -> str:
    """去除控制字符 (保留换行以外的)"""
    return re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', '', text)


def replace_emoji(text: str) -> str:
    """
    将Unicode Emoji替换为 [EMOJI] 占位符
    覆盖常用Emoji Unicode区块
    """
    emoji_pattern = re.compile(
        "[\U0001F600-\U0001F64F"   # 表情符号
        "\U0001F300-\U0001F5FF"     # 杂项符号和象形文字
        "\U0001F680-\U0001F6FF"     # 交通和地图
        "\U0001F1E0-\U0001F1FF"     # 旗帜
        "\U00002600-\U000027BF"     # 杂项符号
        "\U0000FE00-\U0000FE0F"     # 变体选择器
        "\U0001F900-\U0001F9FF"     # 补充符号和象形文字
        "\U0001FA00-\U0001FA6F"     # 国际象棋符号
        "\U0001FA70-\U0001FAFF"     # 符号和象形文字扩展-A
        "]+", flags=re.UNICODE)
    return emoji_pattern.sub('[EMOJI]', text)


def remove_html_tags(text: str) -> str:
    """去除HTML标签"""
    return re.sub(r'<[^>]+>', '', text)


def normalize_repeated_chars(text: str) -> str:
    """规整连续重复字符 (如: 哈哈哈哈哈 -> 哈哈)"""
    return re.sub(r'(.)\1{3,}', r'\1\1', text)


def clean_text(text: str) -> str:
    """
    完整的文本预处理管线 (BRD NLP Step 1)
    返回清洗后的纯文本, 空字符串表示无意义文本
    """
    if not text:
        return ""

    text = text.strip()
    text = remove_urls(text)
    text = remove_html_tags(text)
    text = full_to_half(text)
    text = remove_control_chars(text)
    text = replace_emoji(text)
    text = normalize_repeated_chars(text)

    # 去除首尾空白
    text = text.strip()

    # 纯占位符无意义
    if text == '[EMOJI]':
        return ""

    return text


def is_meaningful(text: str, min_length: int = 2) -> bool:
    """判断清洗后的文本是否有实际语义内容"""
    if not text or len(text) < min_length:
        return False
    # 去除标点数字后的纯文本长度 (Python re不支持\p{P}，用unicodedata过滤P类别)
    stripped = ''.join(c for c in text
                       if not c.isdigit() and not c.isspace()
                       and unicodedata.category(c)[0] != 'P')
    return len(stripped) >= min_length
