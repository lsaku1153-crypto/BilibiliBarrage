<template>
  <div class="page-container">
    <h2 class="page-title">
      <span class="glitch-text" :data-text="'视频舆情详情 #' + $route.params.id">视频舆情详情 #{{ $route.params.id }}</span>
    </h2>

    <!-- 第一行：DPM + 情感 -->
    <el-row :gutter="16" style="margin-bottom:16px">
      <el-col :span="16">
        <ChartPanel title="📊 DPM实时趋势">
          <DpmLineChart :data="dpmData" />
        </ChartPanel>
      </el-col>
      <el-col :span="8">
        <ChartPanel title="🍩 情感极性分布">
          <SentimentPieChart :data="sentimentData" />
        </ChartPanel>
      </el-col>
    </el-row>

    <!-- 第二行：情感趋势 + 相似推荐 -->
    <el-row :gutter="16">
      <el-col :span="14">
        <ChartPanel title="📈 历史情感趋势">
          <TrendLineChart :data="trendData" />
        </ChartPanel>
      </el-col>
      <el-col :span="10">
        <ChartPanel title="🔗 相似观点视频推荐" :plain="true">
          <div v-for="(v, i) in similarVideos" :key="v.video_id" class="hot-item slide-in-right"
            :style="{ animationDelay: `${i * 0.06}s` }" @click="$router.push(`/opinion/video/${v.video_id}`)">
            <span class="hot-rank">{{ i + 1 }}</span>
            <span class="hot-title">{{ v.video_title || v.video_id }}</span>
            <span class="value-up">{{ ((v.similarity_score || 0) * 100).toFixed(0) }}%</span>
          </div>
          <div v-if="similarVideos.length === 0" class="empty-state">暂无相似推荐</div>
        </ChartPanel>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { useRoute } from 'vue-router'
import { useOpinionStore } from '@/store/opinion'
import DpmLineChart from '@/components/charts/DpmLineChart.vue'
import SentimentPieChart from '@/components/charts/SentimentPieChart.vue'
import TrendLineChart from '@/components/charts/TrendLineChart.vue'
import ChartPanel from '@/components/common/ChartPanel.vue'

const route = useRoute()
const opinionStore = useOpinionStore()
const dpmData = ref([])
const sentimentData = ref(null)
const trendData = ref([])
const similarVideos = ref([])

onMounted(async () => {
  console.log('[VideoDetail v3] videoId:', route.params.id)
  const videoId = route.params.id
  const [dpm, sent, trend, similar] = await Promise.allSettled([
    opinionStore.fetchDPM({ video_id: videoId }),
    opinionStore.fetchSentiment({ video_id: videoId }),
    opinionStore.fetchTrend({ video_id: videoId }),
    opinionStore.fetchSimilarOpinion(videoId)
  ])
  if (dpm.status === 'fulfilled') dpmData.value = dpm.value
  if (sent.status === 'fulfilled') sentimentData.value = sent.value
  if (trend.status === 'fulfilled') trendData.value = trend.value
  if (similar.status === 'fulfilled') similarVideos.value = similar.value
})
</script>

<style scoped>
.page-container { animation: fade-in 0.4s ease; }
.page-title { font-size: 18px; margin-bottom: 16px; color: var(--text-primary); }
.hot-item {
  display: flex; align-items: center; gap: 10px;
  padding: 8px 12px; border-bottom: 1px solid rgba(255,255,255,0.03);
  cursor: pointer; border-radius: 4px;
}
.hot-item:hover { background: var(--bg-hover); }
.hot-rank {
  width: 24px; height: 24px; border-radius: 4px;
  display: flex; align-items: center; justify-content: center;
  font-size: 12px; font-weight: bold; background: var(--border-dim); color: var(--primary);
  flex-shrink: 0;
}
.hot-title { flex: 1; font-size: 12px; color: var(--text-primary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.empty-state { text-align: center; color: var(--text-muted); padding: 40px 0; font-size: 13px; }
</style>
