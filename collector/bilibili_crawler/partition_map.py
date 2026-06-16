# -*- coding: utf-8 -*-
"""Bilibili partition tid -> Chinese name mapping"""

PARTITION_MAP: dict[int, str] = {
    1: "\u52a8\u753b", 13: "\u756a\u5267", 167: "\u56fd\u521b",
    3: "\u97f3\u4e50", 129: "\u821e\u8e48",
    4: "\u6e38\u620f", 172: "\u6e38\u620f",
    36: "\u77e5\u8bc6", 188: "\u79d1\u6280",
    160: "\u751f\u6d3b", 211: "\u7f8e\u98df", 217: "\u52a8\u7269\u5708",
    119: "\u9b3c\u755c", 155: "\u65f6\u5c1a",
    5: "\u5a31\u4e50", 181: "\u5f71\u89c6",
    177: "\u7eaa\u5f55\u7247", 23: "\u7535\u5f71", 11: "\u7535\u89c6\u5267",
    193: "\u8d44\u8baf", 202: "\u8d44\u8baf", 223: "\u6c7d\u8f66", 234: "\u8fd0\u52a8",
}

PARTITION_RID_MAP: dict[str, int] = {
    "\u52a8\u753b": 1, "\u756a\u5267": 13, "\u56fd\u521b": 167,
    "\u97f3\u4e50": 3, "\u821e\u8e48": 129,
    "\u6e38\u620f": 4,
    "\u77e5\u8bc6": 36, "\u79d1\u6280": 188,
    "\u751f\u6d3b": 160, "\u7f8e\u98df": 211, "\u52a8\u7269\u5708": 217,
    "\u9b3c\u755c": 119, "\u65f6\u5c1a": 155,
    "\u5a31\u4e50": 5, "\u5f71\u89c6": 181,
    "\u7eaa\u5f55\u7247": 177, "\u7535\u5f71": 23, "\u7535\u89c6\u5267": 11,
    "\u8d44\u8baf": 202, "\u6c7d\u8f66": 223, "\u8fd0\u52a8": 234,
}

RANKING_ALL_RID: int = 0


def partition_name(tid: int) -> str:
    return PARTITION_MAP.get(tid, "\u5176\u4ed6")


def partition_rid(name: str) -> int:
    return PARTITION_RID_MAP.get(name, RANKING_ALL_RID)