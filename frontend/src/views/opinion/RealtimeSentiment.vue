<template>
  <div class="page-container">
    <h2 class="page-title">
      <span class="glitch-text" data-text="实时情感分析">实时情感分析</span>
    </h2>

    <!-- Hero: 实时情感脉冲 -->
    <div class="hero-pulse card-glass" style="margin-bottom:16px;padding:20px 28px;display:flex;align-items:center;gap:24px">
      <div class="pulse-ring" :class="pulseClass">
        <div class="pulse-inner">
          <span class="pulse-value number-bounce" :key="sentimentScore">{{ sentimentScore }}%</span>
          <span class="pulse-label">实时正向率</span>
        </div>
      </div>
      <div class="hero-stats">
        <div class="hero-stat">
          <span class="hero-stat-val value-up">{{ formatNum(sentimentAgg.positive_count) }}</span>
          <span class="hero-stat-label">正向弹幕</span>
        </div>
        <div class="hero-stat">
          <span class="hero-stat-val" style="color:#F59E0B">{{ formatNum(sentimentAgg.neutral_count) }}</span>
          <span class="hero-stat-label">中性弹幕</span>
        </div>
        <div class="hero-stat">
          <span class="hero-stat-val value-down">{{ formatNum(sentimentAgg.negative_count) }}</span>
          <span class="hero-stat-label">负向弹幕</span>
        </div>
        <div class="hero-stat">
          <span class="hero-stat-val" style="color:#64748B">{{ formatNum(sentimentAgg.total_danmaku) }}</span>
          <span class="hero-stat-label">总弹幕量</span>
        </div>
      </div>
    </div>

    <!-- 第二行：水军检测 + 报警流 -->
    <el-row :gutter="16">
      <el-col :span="12">
        <ChartPanel title="🕵️ 水军嫌疑检测">
          <div v-for="(w,i) in waterArmyData.slice(0,6)" :key="w.video_id" class="water-item card-shimmer" :style="{animationDelay:i*0.08+'s'}">
            <span class="water-rank">{{ i+1 }}</span>
            <span class="water-name">{{ w.video_title||w.video_id }}</span>
            <div class="water-bar-track">
              <div class="water-bar-fill alarm-pulse" :style="{width:((w.duplicate_ratio||w.suspect_ratio||0)*100)+'%'}"></div>
            </div>
            <span class="water-pct">{{ ((w.duplicate_ratio||w.suspect_ratio||0)*100).toFixed(0) }}%</span>
          </div>
          <div v-if="!waterArmyData.length" class="empty-state">暂无异常</div>
        </ChartPanel>
      </el-col>
      <el-col :span="12">
        <ChartPanel title="🚨 实时报警流">
          <template #title>
            🚨 实时报警流 <span class="cell-badge alarm">LIVE</span>
          </template>
          <AlarmList :items="alarmData.slice(0, 8)" empty-text="暂无报警" />
        </ChartPanel>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, computed, onMounted } from 'vue'
import { useOpinionStore } from '@/store/opinion'
import ChartPanel from '@/components/common/ChartPanel.vue'
import AlarmList from '@/components/common/AlarmList.vue'

const opinionStore = useOpinionStore()
const sentimentAgg = ref({ positive_count:0, neutral_count:0, negative_count:0, total_danmaku:0 })
const waterArmyData = ref([])
const alarmData = ref([])

const sentimentScore = computed(() => {
  const t = sentimentAgg.value.positive_count + sentimentAgg.value.neutral_count + sentimentAgg.value.negative_count || 1
  return ((sentimentAgg.value.positive_count / t) * 100).toFixed(1)
})

const pulseClass = computed(() => {
  const s = parseFloat(sentimentScore.value)
  return s > 60 ? 'pulse-positive' : s > 35 ? 'pulse-neutral' : 'pulse-negative'
})

function formatNum(n) {
  if (!n) return '0'
  return n >= 10000 ? (n/10000).toFixed(1)+'万' : n.toLocaleString()
}

onMounted(async () => {
  const sent = await opinionStore.fetchSentiment().catch(() => null)
  if (sent) sentimentAgg.value = sent
  waterArmyData.value = await opinionStore.fetchWaterArmy().catch(() => [])
  alarmData.value = await opinionStore.fetchAlarms().catch(() => [])
})
</script>

<style scoped>
.page-container { animation: fade-in 0.4s ease; }
.page-title { font-size: 18px; margin-bottom: 16px; color: var(--text-primary); }

/* Hero Pulse */
.hero-pulse { overflow: hidden; position: relative; }
.pulse-ring { width: 120px; height: 120px; border-radius: 50%; display: flex; align-items: center; justify-content: center; position: relative; flex-shrink: 0; }
.pulse-ring::before { content: ''; position: absolute; inset: -8px; border-radius: 50%; animation: glow-ring 3s ease-in-out infinite; }
.pulse-positive { background: rgba(16,185,129,0.08); }
.pulse-positive::before { border: 2px solid rgba(16,185,129,0.3); }
.pulse-neutral { background: rgba(245,158,11,0.08); }
.pulse-neutral::before { border: 2px solid rgba(245,158,11,0.3); }
.pulse-negative { background: rgba(239,68,68,0.08); }
.pulse-negative::before { border: 2px solid rgba(239,68,68,0.3); }
.pulse-inner { text-align: center; z-index: 1; }
.pulse-value { font-size: 28px; font-weight: 800; font-family: "JetBrains Mono",monospace; color: var(--text-primary); display: block; }
.pulse-label { font-size: 11px; color: var(--text-muted); margin-top: 2px; display: block; }
.hero-stats { display: flex; gap: 28px; flex: 1; }
.hero-stat { text-align: center; }
.hero-stat-val { font-size: 22px; font-weight: 700; font-family: "JetBrains Mono",monospace; display: block; }
.hero-stat-label { font-size: 11px; color: var(--text-muted); margin-top: 2px; display: block; }

.cell-badge { font-size: 10px; font-weight: 700; padding: 2px 8px; border-radius: 4px; }
.cell-badge.alarm { color: var(--sentiment-negative); background: rgba(239,68,68,0.08); animation: alarm-pulse 2s ease-in-out infinite; }

/* Water Army */
.water-item { display: flex; align-items: center; gap: 10px; padding: 8px 12px; border-radius: 8px; margin-bottom: 4px; transition: all 0.2s ease; animation: fade-in-up 0.4s ease both; position: relative; overflow: hidden; }
.water-item:hover { transform: translateX(3px); background: rgba(251,114,153,0.04); }
.water-rank { width: 22px; height: 22px; border-radius: 4px; display: flex; align-items: center; justify-content: center; font-size: 11px; font-weight: 700; background: rgba(239,68,68,0.1); color: #EF4444; flex-shrink: 0; }
.water-name { flex: 1; font-size: 12px; color: var(--text-primary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.water-bar-track { width: 80px; height: 4px; background: #F1F5F9; border-radius: 2px; overflow: hidden; }
.water-bar-fill { height: 100%; border-radius: 2px; background: #EF4444; transition: width 0.6s ease; }
.water-pct { font-size: 11px; font-weight: 600; color: #EF4444; width: 32px; text-align: right; flex-shrink: 0; }

.empty-state { text-align: center; color: var(--text-muted); padding: 40px 0; font-size: 13px; }
</style>
