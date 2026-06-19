<template>
  <div class="page-container">
    <h2 class="page-title">
      <span class="glitch-text" data-text="推荐视频">推荐视频</span>
    </h2>
    <el-row :gutter="16">
      <el-col :span="6" v-for="(v, i) in videos" :key="v.video_id">
        <div class="glass-panel video-card card-lift-glow" 
          :style="{ animationDelay: `${i * 0.08}s` }"
          @click="$router.push(`/opinion/video/${v.video_id}`)">
          <div class="video-cover">{{ v.video_title || v.video_id }}</div>
          <div class="video-meta">
            <span class="video-dpm">DPM {{ parseFloat(v.dpm_boost || 0).toFixed(1) }}</span>
            <span class="video-score value-up">{{ (parseFloat(v.rec_score || v.recommend_score || 0) * 100).toFixed(0) }}%</span>
          </div>
          <div class="video-shimmer"></div>
        </div>
      </el-col>
    </el-row>
    <div v-if="!videos.length" class="empty-state card-glass" style="padding:48px;text-align:center">
      <div class="loader-spinner"></div>
      <p style="margin-top:12px;color:var(--text-muted)">等待推荐数据...</p>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { useOpinionStore } from '@/store/opinion'

const opinionStore = useOpinionStore()
const videos = ref([])

onMounted(async () => {
  videos.value = await opinionStore.fetchRecommendVideos().catch(() => [])
})
</script>

<style scoped>
.page-container { animation: fade-in 0.4s ease; }
.page-title { font-size: 18px; margin-bottom: 16px; color: var(--text-primary); }

.video-card {
  padding: 16px; cursor: pointer; height: 170px;
  display: flex; flex-direction: column; justify-content: space-between;
  position: relative; overflow: hidden;
  animation: fade-in-up 0.4s ease both;
  transition: all 0.35s cubic-bezier(0.22, 0.61, 0.36, 1);
}
.video-card:hover {
  transform: translateY(-6px);
  box-shadow: 0 12px 40px rgba(251,114,153,0.15), 0 4px 12px rgba(35,173,229,0.1);
  border-color: var(--bili-pink-dim);
}
.video-cover {
  font-size: 14px; font-weight: 600; color: var(--text-primary);
  overflow: hidden; text-overflow: ellipsis; display: -webkit-box;
  -webkit-line-clamp: 3; -webkit-box-orient: vertical;
  line-height: 1.5; position: relative; z-index: 1;
}
.video-meta {
  display: flex; justify-content: space-between; align-items: center;
  font-size: 12px; position: relative; z-index: 1;
}
.video-dpm { color: var(--text-muted); font-family: "JetBrains Mono", monospace; }
.video-score { font-weight: 700; font-size: 13px; }

.video-shimmer {
  position: absolute; inset: 0;
  background: linear-gradient(105deg, transparent 40%, rgba(251,114,153,0.06) 45%, rgba(35,173,229,0.06) 50%, transparent 55%);
  background-size: 200% 100%;
  animation: card-shimmer 4s ease-in-out infinite;
  pointer-events: none;
}

/* Galaxy loader spinner */
.loader-spinner {
  width: 32px; height: 32px; margin: 0 auto;
  border: 3px solid var(--border-subtle);
  border-top-color: var(--bili-pink);
  border-radius: 50%;
  animation: spin-slow 0.8s linear infinite;
}
@keyframes spin-slow { to { transform: rotate(360deg); } }
</style>
