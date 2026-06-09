<template>
  <div class="page-container">
    <h2 class="page-title">
      <span class="glitch-text" data-text="离线报表中心">离线报表中心</span>
    </h2>

    <el-row :gutter="16" style="margin-bottom:16px">
      <el-col :span="12">
        <ChartPanel title="🏥 UP主健康度排行">
          <div ref="healthChartRef" style="width:100%;height:100%"></div>
        </ChartPanel>
      </el-col>
      <el-col :span="12">
        <ChartPanel title="🏆 分区排行">
          <div ref="partitionChartRef" style="width:100%;height:100%"></div>
        </ChartPanel>
      </el-col>
    </el-row>

    <el-row :gutter="16" style="margin-bottom:16px">
      <el-col :span="12">
        <ChartPanel title="📝 全站词云" :plain="true">
          <WordCloudChart :data="wordcloudData" />
        </ChartPanel>
      </el-col>
      <el-col :span="12">
        <ChartPanel title="👤 用户活跃度画像">
          <div ref="profileChartRef" style="width:100%;height:100%"></div>
        </ChartPanel>
      </el-col>
    </el-row>

    <el-row :gutter="16" style="margin-bottom:16px">
      <el-col :span="24">
        <ChartPanel title="📈 情感趋势历史">
          <TrendLineChart :data="trendData" />
        </ChartPanel>
      </el-col>
    </el-row>

    <el-row :gutter="16">
      <el-col :span="12">
        <ChartPanel title="🔗 弹幕互动关联">
          <el-table :data="engagementData" stripe size="small" max-height="240">
            <el-table-column prop="video_id" label="视频ID" width="130" />
            <el-table-column prop="video_title" label="标题" show-overflow-tooltip />
            <el-table-column prop="danmaku_count" label="弹幕数" width="80" />
            <el-table-column prop="positive_ratio" label="正向率" width="75">
              <template #default="{ row }">
                <span :class="(row.positive_ratio||0) > 0.5 ? 'value-up' : 'value-down'">
                  {{ ((row.positive_ratio || 0) * 100).toFixed(0) }}%
                </span>
              </template>
            </el-table-column>

          </el-table>
        </ChartPanel>
      </el-col>
      <el-col :span="12">
        <ChartPanel title="⚠️ UP主流失风险">
          <div v-for="(u, i) in churnData.slice(0, 6)" :key="u.up_id" class="churn-item slide-in-right"
            :style="{ animationDelay: `${i * 0.06}s` }">
            <span class="churn-rank" :class="churnClass(u.risk_level)">{{ i + 1 }}</span>
            <span class="churn-name">{{ u.up_name || 'UP' + u.up_id }}</span>
            <el-progress
              :percentage="Math.round(u.health_drop_pct || u.churn_probability * 100 || 0)"
              :color="churnProgressColor((u.health_drop_pct || u.churn_probability * 100 || 0) / 100)"
              :stroke-width="6"
              style="flex:1;margin:0 12px"
            />
            <span class="churn-label">{{ u.risk_level || '--' }}</span>
          </div>
          <div v-if="churnData.length === 0" class="empty-state">暂无风险数据</div>
        </ChartPanel>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import { useOpinionStore } from '@/store/opinion'
import WordCloudChart from '@/components/charts/WordCloudChart.vue'
import TrendLineChart from '@/components/charts/TrendLineChart.vue'
import ChartPanel from '@/components/common/ChartPanel.vue'

const opinionStore = useOpinionStore()

const wordcloudData = ref([])
const trendData = ref([])
const engagementData = ref([])
const churnData = ref([])

const healthChartRef = ref(null)
const partitionChartRef = ref(null)
const profileChartRef = ref(null)

let healthChart = null, partitionChart = null, profileChart = null
const ro = []

function initHealthChart(data) {
  if (!healthChartRef.value) return
  healthChart = echarts.init(healthChartRef.value, 'dark')
  const sorted = [...data].sort((a,b) => (b.health_score||0) - (a.health_score||0)).slice(0, 10)
  const names = sorted.map(d => d.up_name || 'UP' + d.up_id)
  const scores = sorted.map(d => d.health_score || 0)
  healthChart.setOption({
    backgroundColor: "transparent",
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    grid: { top: 4, right: 24, bottom: 4, left: 90 },
    xAxis: { type: "value", axisLabel: { color: "#475569", fontSize: 10 }, splitLine: { lineStyle: { color: "rgba(255,255,255,0.04)" } } },
    yAxis: { type: "category", data: names.reverse(), inverse: true, axisLabel: { color: "#475569", fontSize: 10 }, axisLine: { show: false }, axisTick: { show: false } },
    series: [{
      type: "bar", data: scores.reverse().map(v => ({ value: v, itemStyle: {
        color: new echarts.graphic.LinearGradient(0,0,1,0,[
          {offset:0,color:'rgba(251,114,153,0.7)'},{offset:1,color:'rgba(35,173,229,0.7)'}
        ])
      }})),
      barWidth: 14, itemStyle: { borderRadius: [0,7,7,0] }
    }]
  })
}

function initPartitionChart(data) {
  if (!partitionChartRef.value) return
  partitionChart = echarts.init(partitionChartRef.value, 'dark')
  const sorted = [...data].sort((a,b) => (b.avg_dpm||0) - (a.avg_dpm||0)).slice(0, 8)
  const names = sorted.map(d => d.video_partition || d.partition_name || d.partition || '')
  const vals = sorted.map(d => d.avg_dpm || d.dpm_avg || 0)
  partitionChart.setOption({
    backgroundColor: "transparent",
    tooltip: { trigger: "axis" },
    grid: { top: 4, right: 24, bottom: 4, left: 72 },
    xAxis: { type: "value", axisLabel: { color: "#475569", fontSize: 10 }, splitLine: { lineStyle: { color: "rgba(255,255,255,0.04)" } } },
    yAxis: { type: "category", data: names.reverse(), inverse: true, axisLabel: { color: "#475569", fontSize: 10 }, axisLine: { show: false }, axisTick: { show: false } },
    series: [{
      type: "bar", data: vals.reverse().map((v,i) => ({ value: v, itemStyle: {
        color: ['#FB7299','#F97316','#EAB308','#22C55E','#06B6D4','#3B82F6','#8B5CF6','#EC4899'][i] || '#FB7299'
      }})),
      barWidth: 14, itemStyle: { borderRadius: [0,7,7,0] }
    }]
  })
}

function initProfileChart(data) {
  if (!profileChartRef.value) return
  profileChart = echarts.init(profileChartRef.value, 'dark')
  const tagCounts = {}
  const tagNames = { PASSIVE_VIEWER: '被动观看', ACTIVE_FAN: '活跃粉丝', CRITIC: '批评者', TROLL: '引战刷屏', UNKNOWN: '未分类' }
  ;(data || []).forEach(d => {
    const tag = d.user_tag || 'UNKNOWN'
    tagCounts[tag] = (tagCounts[tag] || 0) + 1
  })
  const pieData = Object.entries(tagCounts).map(([k, v]) => ({ name: tagNames[k] || k, value: v }))
  profileChart.setOption({
    backgroundColor: 'transparent',
    tooltip: { trigger: 'item', formatter: '{b}: {c}人 ({d}%)' },
    legend: { orient: 'vertical', right: 8, top: 'center', textStyle: { color: '#475569', fontSize: 10 } },
    series: [{
      type: 'pie', radius: ['45%','70%'], center: ['40%','52%'],
      data: pieData,
      label: { show: false },
      itemStyle: { borderRadius: 4, borderColor: 'rgba(15,23,42,0.8)', borderWidth: 2 },
      emphasis: { scaleSize: 6 }
    }]
  })
}

function churnClass(level) {
  return { 'HIGH': 'churn-high', 'MEDIUM': 'churn-medium', 'LOW': 'churn-low' }[level] || ''
}
function churnProgressColor(prob) {
  if (prob >= 0.7) return '#FF4757'
  if (prob >= 0.4) return '#FFC107'
  return '#10B981'
}

onMounted(async () => {
  nextTick(async () => {
    try {
      const [health, partition, wc, trend, engagement, churn, profile] = await Promise.allSettled([
        opinionStore.fetchUpHealth(), opinionStore.fetchPartitionRanking(),
        opinionStore.fetchWordcloud(), opinionStore.fetchTrend(),
        opinionStore.fetchEngagementLink(), opinionStore.fetchChurnRisk(),
        opinionStore.fetchUserProfile()
      ])
      if (health.status === 'fulfilled') initHealthChart(health.value)
      if (partition.status === 'fulfilled') initPartitionChart(partition.value)
      if (wc.status === 'fulfilled') wordcloudData.value = wc.value
      if (trend.status === 'fulfilled') trendData.value = trend.value
      if (engagement.status === 'fulfilled') engagementData.value = engagement.value.slice(0, 15)
      if (churn.status === 'fulfilled') churnData.value = churn.value
      if (profile.status === 'fulfilled') initProfileChart(profile.value)
    } catch { /* silent */ }
  })

  const refs = [healthChartRef, partitionChartRef, profileChartRef]
  refs.forEach(r => {
    if (r.value) {
      const obs = new ResizeObserver(() => { healthChart?.resize(); partitionChart?.resize(); profileChart?.resize() })
      obs.observe(r.value); ro.push(obs)
    }
  })
})

onUnmounted(() => {
  ro.forEach(o => o.disconnect())
  healthChart?.dispose(); partitionChart?.dispose(); profileChart?.dispose()
})
</script>

<style scoped>
.page-container { animation: fade-in 0.4s ease; }
.page-title { font-size: 18px; margin-bottom: 16px; color: var(--text-primary); }
.churn-item { display: flex; align-items: center; gap: 8px; padding: 6px 0; border-bottom: 1px solid rgba(255,255,255,0.03); }
.churn-rank { width: 22px; height: 22px; border-radius: 4px; display: flex; align-items: center; justify-content: center; font-size: 11px; font-weight: bold; color: #fff; }
.churn-high { background: var(--alarm-critical); }
.churn-medium { background: var(--alarm-medium); color: #000; }
.churn-low { background: var(--alarm-low); }
.churn-name { width: 100px; font-size: 12px; color: var(--text-primary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.churn-label { font-size: 11px; color: var(--text-muted); width: 50px; text-align: right; }
.empty-state { text-align: center; color: var(--text-muted); padding: 40px 0; font-size: 13px; }
</style>
