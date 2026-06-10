#!/usr/bin/env python3
import sys, os, json, random, hashlib, argparse
from datetime import datetime, timedelta, timezone
from collections import defaultdict

NLP_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'collector', 'bilibili-spark', 'src', 'main', 'python')
sys.path.insert(0, NLP_PATH)

import pymysql
from preprocess import clean_text, is_meaningful
from segmenter import Segmenter
from sentiment import SentimentAnalyzer
from aggression import AggressionDetector
from keywords import KeywordExtractor
from config import STOP_WORDS

DB_CONFIG = {'host':'127.0.0.1','port':3306,'user':'root','password':'123456','database':'bilibili_opinion','charset':'utf8mb4'}

VIDEOS = [
    {'video_id':'BV1xx411c7mD','video_title':'Python 从入门到实践','video_partition':'编程','up_id':100001,'up_name':'码农老张'},
    {'video_id':'BV0gg300l6wM','video_title':'米其林三星大厨家常菜教学','video_partition':'美食','up_id':789012345,'up_name':'美食猎人'},
    {'video_id':'BV1pW41187Tx','video_title':'2026 春季新番导视','video_partition':'动画','up_id':200002,'up_name':'动漫速递'},
    {'video_id':'BV1ws411S7wS','video_title':'iPhone 18 Pro 深度测评','video_partition':'科技','up_id':300003,'up_name':'数码先锋'},
    {'video_id':'BV1gx411w7Jc','video_title':'30 天健身挑战 Day 15','video_partition':'健身','up_id':400004,'up_name':'铁馆阿强'},
]

POSITIVE_TEXTS = ['太强了！','讲得真好','学到了','三连了','支持 UP 主','666','非常好','感谢分享','干货满满','喜欢这个系列','每天必看','高质量','太棒了','厉害','真的很用心','业界良心','完美','终于等到了','期待下一期','这个好','牛逼','收藏了','经典','感谢','很有帮助']
NEUTRAL_TEXTS = ['打卡','来了','前排','第一','有人吗','第 2','看看','路过','冒泡','哈哈','emm','还行吧','还可以','就这样','mark','先收藏再看','占个位置','火钳刘明','日常打卡','签到']
NEGATIVE_TEXTS = ['不行','太水了','浪费时间','取关了','什么玩意','不好看','失望','没用','废话太多','广告真多','这也叫教程？','没意思','无聊','差评','不如以前了','标题党','骗点击','退钱','烂','完全看不下去']

print('Pipeline module loaded OK')
