<template>
  <div class="cockpit bg-gradient-soft">
    <!-- 粒子背景 -->
    <div class="particles-container">
      <span class="particle"></span><span class="particle"></span><span class="particle"></span>
      <span class="particle"></span><span class="particle"></span><span class="particle"></span>
    </div>
    <!-- 扫描线 -->
    <div class="scan-line-overlay"></div>

    <!-- ===== 顶部指令栏 ===== -->
    <header class="topbar">
      <div class="topbar-left">
        <span class="sys-indicator indicator-live"></span>
        <span class="sys-label">SENTINEL</span>
        <span class="sys-time metric-font">{{ currentTime }}</span>
      </div>
      <nav class="topbar-tabs">
        <button v-for="t in tabs" :key="t.key" class="tab-btn" :class="{ active: activeTab === t.key }" @click="switchTab(t.key)">
          <span class="tab-icon">{{ t.icon }}</span>{{ t.label }}
        </button>
      </nav>
      <div class="topbar-right">
        <span class="alarm-bell alarm-pulse" v-if="alarmCount" @click="switchTab('hot')">
          <span class="bell-icon">&#x1F514;</span>
          <span class="alarm-num" :class="{'number-bounce':alarmBounce}" :key="alarmCount">{{ alarmCount }}</span>条报警
        </span>
        <el-dropdown trigger="click" @command="handleCommand">
          <span class="user-chip">{{ authStore.user?.username }}</span>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item command="admin">管理后台</el-dropdown-item>
              <el-dropdown-item command="logout">退出</el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
      </div>
    </header>

    <!-- ===== 单Transition包裹三个剖面 ===== -->
    <Transition name="profile" mode="out-in">
      <!-- 全景 -->
      <div v-if="activeTab === 'overview'" key="overview" class="profile-grid">
        <div class="cell cell-dpm card card-lift-glow card-stagger-1 card-shimmer">
          <div class="cell-head"><span class="cell-title">DPM 实时趋势</span><span class="cell-badge live pulse-dot">LIVE</span></div>
          <div class="cell-body"><DpmLineChart :data="dpmData" /></div>
        </div>
        <div class="cell cell-sentiment card card-lift-glow card-stagger-2">
          <div class="cell-head"><span class="cell-title">情感分布</span></div>
          <div class="cell-body"><SentimentPieChart :data="sentimentData" /></div>
        </div>
        <div class="cell cell-hot card card-lift-glow card-stagger-3">
          <div class="cell-head"><span class="cell-title">突发热点</span><span class="cell-subtitle">TOP 10</span></div>
          <div class="cell-body scroll">
            <div v-for="(v,i) in hotVideos" :key="v.video_id" class="rank-row" :style="{animationDelay:i*0.04+'s'}"><span class="rank-num" :class="i<3?'top':''">{{ i+1 }}</span><span class="rank-name">{{ v.video_title||v.video_id }}</span><span class="value-up rank-val">{{ v.dpm||'-' }}</span></div>
            <div v-if="!hotVideos.length" class="empty shimmer-underline">等待数据...</div>
          </div>
        </div>
        <div class="cell cell-wordcloud card card-lift-glow card-stagger-4">
          <div class="cell-head"><span class="cell-title">高频词云</span></div>
          <div class="cell-body"><WordCloudChart :data="wordcloudData" /></div>
        </div>
        <div class="cell cell-heatmap card card-lift-glow card-stagger-5">
          <div class="cell-head"><span class="cell-title">情感热力图</span><span class="cell-subtitle">点击跳转</span></div>
          <div class="cell-body"><SentimentHeatmap :data="heatmapData" @segment-click="onHeatmapClick" /></div>
        </div>
        <div class="cell cell-health card card-lift-glow card-stagger-6">
          <div class="cell-head"><span class="cell-title">UP满意度</span></div>
          <div class="cell-body scroll">
            <div v-for="(u,i) in upHealthData.slice(0,6)" :key="u.up_id" class="rank-row" :style="{animationDelay:i*0.05+'s'}"><span class="rank-num" :class="healthTier(u.health_score)">{{ i+1 }}</span><span class="rank-name">{{ u.up_name||'UP#'+u.up_id }}</span><div class="health-track"><div class="health-fill" :style="{width:(u.health_score||0)+'%',background:healthColor(u.health_score)}"></div></div><span class="metric-font rank-val" :style="{color:healthColor(u.health_score)}">{{ u.health_score||0 }}</span></div>
            <div v-if="!upHealthData.length" class="empty">等待数据...</div>
          </div>
        </div>
      </div>

      <!-- 热点 -->
      <div v-else-if="activeTab === 'hot'" key="hot" class="profile-grid profile-hot">
        <div class="cell card card-lift-glow card-stagger-1 card-shimmer" style="grid-column:1/3">
          <div class="cell-head"><span class="cell-title">实时报警聚焦</span><span class="cell-badge alarm">{{ alarmList.length }}条</span></div>
          <div class="cell-body scroll">
            <AlarmList :items="alarmList.slice(0, 8)" :delay="0.06" empty-text="暂无报警" />
            <div v-if="!alarmList.length" class="empty">暂无报警</div>
          </div>
        </div>
        <div class="cell card card-lift-glow card-stagger-2">
          <div class="cell-head"><span class="cell-title">水军嫌疑</span></div>
          <div class="cell-body scroll">
            <div v-for="(w,i) in waterArmyData.slice(0,8)" :key="i" class="rank-row"><span class="rank-num">{{ i+1 }}</span><span class="rank-name">{{ w.video_title||w.video_id }}</span><span class="value-down rank-val">{{ ((w.duplicate_ratio||w.suspect_ratio||0)*100).toFixed(0) }}%</span></div>
            <div v-if="!waterArmyData.length" class="empty">暂无</div>
          </div>
        </div>
        <div class="cell card card-lift-glow card-stagger-3">
          <div class="cell-head"><span class="cell-title">UP情绪指数</span></div>
          <div class="cell-body scroll">
            <div v-for="(u,i) in upIndexData.slice(0,8)" :key="i" class="rank-row"><span class="rank-num">{{ i+1 }}</span><span class="rank-name">{{ u.up_name||'UP#'+u.up_id }}</span><span class="metric-font rank-val" :style="{color:(u.satisfaction_score||0)>60?'#10B981':(u.satisfaction_score||0)>30?'#F59E0B':'#EF4444'}">{{ u.satisfaction_score||u.index_value||'-' }}</span></div>
            <div v-if="!upIndexData.length" class="empty">暂无</div>
          </div>
        </div>
        <div class="cell card card-lift-glow card-stagger-4">
          <div class="cell-head"><span class="cell-title">分区排行</span></div>
          <div class="cell-body scroll">
            <div v-for="(p,i) in partitionData.slice(0,8)" :key="p.video_partition||i" class="rank-row"><span class="rank-num" :class="i<3?'top':''">{{ i+1 }}</span><span class="rank-name">{{ p.video_partition||'分区'+(p.partition_id||i) }}</span><span class="metric-font rank-val">{{ p.total_danmaku||p.avg_dpm||'-' }}</span></div>
            <div v-if="!partitionData.length" class="empty">暂无</div>
          </div>
        </div>
      </div>

      <!-- UP主 -->
      <div v-else key="up" class="profile-grid profile-up">
        <div class="cell card card-lift-glow card-stagger-1" style="grid-column:1/3">
          <div class="cell-head"><span class="cell-title">UP健康预警</span></div>
          <div class="cell-body scroll">
            <div v-for="(c,i) in churnData" :key="c.up_id||i" class="rank-row"><span class="rank-num" :class="c.risk_level==='CRITICAL'?'t-c':c.risk_level==='HIGH'?'t-b':'t-a'">{{ i+1 }}</span><span class="rank-name">{{ c.up_name||'UP#'+c.up_id }}</span><div class="health-track"><div class="health-fill" :style="{width:Math.max(0,100-(c.current_health||50))+'%',background:(c.current_health||50)<30?'#EF4444':(c.current_health||50)<50?'#F59E0B':'#10B981'}"></div></div><span class="metric-font rank-val">{{ Math.round(Math.max(0, 100 - (c.current_health || 50))) }}%</span></div>
            <div v-if="!churnData.length" class="empty">暂无</div>
          </div>
        </div>
        <div class="cell card card-lift-glow card-stagger-2">
          <div class="cell-head"><span class="cell-title">UP情绪指数</span></div>
          <div class="cell-body scroll">
            <div v-for="(u,i) in upIndexData.slice(0,8)" :key="'upidx2-'+i" class="rank-row"><span class="rank-num">{{ i+1 }}</span><span class="rank-name">{{ u.up_name||'UP#'+u.up_id }}</span><span class="metric-font rank-val" :style="{color:(u.satisfaction_score||0)>60?'#10B981':(u.satisfaction_score||0)>30?'#F59E0B':'#EF4444'}">{{ u.satisfaction_score||'-' }}</span></div>
            <div v-if="!upIndexData.length" class="empty">暂无</div>
          </div>
        </div>
        <div class="cell card card-lift-glow card-stagger-3">
          <div class="cell-head"><span class="cell-title">UP健康度排行</span></div>
          <div class="cell-body scroll">
            <div v-for="(u,i) in upHealthData.slice(0,10)" :key="'uph2-'+u.up_id" class="rank-row"><span class="rank-num" :class="healthTier(u.health_score)">{{ i+1 }}</span><span class="rank-name">{{ u.up_name||'UP#'+u.up_id }}</span><div class="health-track"><div class="health-fill" :style="{width:(u.health_score||0)+'%',background:healthColor(u.health_score)}"></div></div><span class="metric-font rank-val" :style="{color:healthColor(u.health_score)}">{{ u.health_score||0 }}</span></div>
            <div v-if="!upHealthData.length" class="empty">暂无</div>
          </div>
        </div>
      </div>
    </Transition>

    <!-- Toast 告警通知队列 -->
    <div class="toast-stack">
      <TransitionGroup name="toast">
        <div v-for="t in toasts" :key="t.id" class="toast card-glass card-lift" :class="'t-'+((t.severity||'low').toLowerCase())" @click="switchTab('hot')">
          <div class="toast-grade">{{ t.severity||'LOW' }} ALERT</div>
          <div class="toast-msg">{{ t.video_title||'未知视频' }}</div>
          <div class="toast-sample" v-if="t.sample_text">"{{ t.sample_text }}"</div>
        </div>
      </TransitionGroup>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, onUnmounted, nextTick } from 'vue'
import { useRouter } from 'vue-router'
import dayjs from 'dayjs'
import utc from 'dayjs/plugin/utc'
import { useAuthStore } from '@/store/auth'
import { useOpinionStore } from '@/store/opinion'
import AlarmList from '@/components/common/AlarmList.vue'
import { useWebsocketStore } from '@/store/websocket'
import DpmLineChart from '@/components/charts/DpmLineChart.vue'
import SentimentPieChart from '@/components/charts/SentimentPieChart.vue'
import WordCloudChart from '@/components/charts/WordCloudChart.vue'
import SentimentHeatmap from '@/components/charts/SentimentHeatmap.vue'

dayjs.extend(utc)

const router = useRouter()
const authStore = useAuthStore()
const opinionStore = useOpinionStore()
const wsStore = useWebsocketStore()

const tabs = [
  { key: 'overview', label: '全景', icon: '◉' },
  { key: 'hot', label: '热点', icon: '◆' },
  { key: 'up', label: 'UP主', icon: '⬡' }
]
const activeTab = ref('overview')
const alarmBounce = ref(false)
const currentTime = ref('')
const timers = []

const dpmData = ref([])
const sentimentData = ref(null)
const hotVideos = ref([])
const wordcloudData = ref([])
const heatmapData = ref([])
const upHealthData = ref([])
const alarmList = ref([])
const waterArmyData = ref([])
const upIndexData = ref([])
const churnData = ref([])
const partitionData = ref([])
const toasts = ref([])
let tid = 0

const alarmCount = computed(() => alarmList.value.length)

function formatTime(t) { return t ? dayjs.utc(t).format('HH:mm:ss') : '' }
function updateClock() { currentTime.value = dayjs().format('YYYY-MM-DD HH:mm:ss') }
function healthColor(s) { return s>=80?'#10B981':s>=60?'#F59E0B':'#EF4444' }
function healthTier(s) { return s>=80?'t-a':s>=60?'t-b':'t-c' }
function switchTab(key) { activeTab.value = key }
function pushToast(a) { const id=++tid; toasts.value.unshift({...a,id}); setTimeout(()=>dismiss(id),6000) }
function dismiss(id) { toasts.value=toasts.value.filter(t=>t.id!==id) }
function onHeatmapClick({videoId}) { if(videoId) router.push('/opinion/video/'+videoId) }
function handleCommand(c) { if(c==='logout'){authStore.logout();router.push('/login')}else if(c==='admin')router.push('/admin/users') }

function triggerAlarmBounce() {
  alarmBounce.value = true
  setTimeout(() => alarmBounce.value = false, 500)
}

async function pollData() {
  console.log('[Dashboard v3] pollData running...');
  try {
    const r = await Promise.allSettled([
      opinionStore.fetchDPM(), opinionStore.fetchSentiment(), opinionStore.fetchHotVideos(),
      opinionStore.fetchHotwords(), opinionStore.fetchSentimentRaw(),
      opinionStore.fetchUpHealth(), opinionStore.fetchAlarms(),
      opinionStore.fetchWaterArmy(), opinionStore.fetchUpIndex(),
      opinionStore.fetchChurnRisk(), opinionStore.fetchPartitionRanking()
    ])
    if(r[0].status==='fulfilled') dpmData.value = r[0].value
    if(r[1].status==='fulfilled') sentimentData.value = r[1].value
    if(r[2].status==='fulfilled') hotVideos.value = r[2].value
    if(r[3].status==='fulfilled') wordcloudData.value = r[3].value
    if(r[4].status==='fulfilled') heatmapData.value = r[4].value
    if(r[5].status==='fulfilled') upHealthData.value = r[5].value
    if(r[6].status==='fulfilled' && r[6].value.length) {
      const prevCount = alarmList.value.length
      const seen = new Set(alarmList.value.map(a => a.alarm_time+a.video_id))
      const fresh = r[6].value.filter(a => !seen.has(a.alarm_time+(a.video_id||'')))
      if(fresh.length) {
        alarmList.value = [...fresh, ...alarmList.value].slice(0, 50)
        fresh.slice(0, 3).forEach(pushToast)
        if(alarmList.value.length > prevCount) triggerAlarmBounce()
      }
    }
    if(r[7].status==='fulfilled') waterArmyData.value = r[7].value
    if(r[8].status==='fulfilled') upIndexData.value = r[8].value
    if(r[9].status==='fulfilled') churnData.value = r[9].value
    if(r[10].status==='fulfilled') partitionData.value = r[10].value
    console.log('[Dashboard v3] pollData results: dpm='+(r[0].value||[]).length+' sent='+(typeof r[1].value),' hotVid='+(r[2].value||[]).length+' hotw='+(r[3].value||[]).length+' heatmap='+(r[4].value||[]).length)
  } catch(e) { console.error('[Dashboard v3] pollData error:', e) }
}

onMounted(() => {
  updateClock()
  timers.push(setInterval(updateClock, 1000))
  pollData()
  timers.push(setInterval(pollData, 5000))
  wsStore.connect()
  timers.push(setInterval(() => {
    if(wsStore.newAlarms.length > 0) {
      const f = [...wsStore.newAlarms]
      alarmList.value = [...f, ...alarmList.value].slice(0, 50)
      f.slice(0, 3).forEach(pushToast)
      wsStore.newAlarms = []
      triggerAlarmBounce()
    }
  }, 2000))
})
onUnmounted(() => { timers.forEach(clearInterval); wsStore.disconnect() })
</script>

<style scoped lang="scss">
.cockpit { width:100vw; height:100vh; display:flex; flex-direction:column; overflow:hidden; position:relative; }

/* === 顶部栏 === */
.topbar {
  height:52px; display:flex; align-items:center; justify-content:space-between;
  padding:0 20px; background:var(--bg-surface); border-bottom:1px solid var(--border-subtle);
  flex-shrink:0; z-index:10;
}
.topbar-left { display:flex; align-items:center; gap:10px; }
.sys-indicator { width:7px; height:7px; border-radius:50%; background:var(--sentiment-positive); }
.sys-label { font-size:12px; font-weight:700; color:var(--text-secondary); letter-spacing:2px; }
.sys-time { font-size:12px; color:var(--text-muted); margin-left:8px; }
.topbar-tabs { display:flex; gap:4px; background:#F3F4F6; border-radius:12px; padding:3px; }
.tab-btn {
  padding:6px 18px; border:none; border-radius:10px;
  background:transparent; color:var(--text-secondary); font-size:13px; font-weight:500;
  cursor:pointer; transition:all 0.25s cubic-bezier(0.22,0.61,0.36,1);
  display:flex; align-items:center; gap:5px;
  &.active { background:#fff; color:var(--bili-pink); font-weight:600; box-shadow:var(--shadow-sm); }
  &:hover:not(.active) { color:var(--text-primary); }
}
.tab-icon { font-size:10px; }
.topbar-right { display:flex; align-items:center; gap:14px; }
.alarm-bell {
  display:flex; align-items:center; gap:6px;
  font-size:12px; color:var(--sentiment-negative); cursor:pointer; font-weight:600;
  padding:4px 10px; border-radius:8px; background:rgba(239,68,68,0.06);
  transition:all 0.3s;
  &:hover { background:rgba(239,68,68,0.12); transform:scale(1.03); }
}
.bell-icon { font-size:13px; }
.alarm-num { font-size:15px; font-weight:800; margin:0 1px; }
.user-chip {
  font-size:12px; color:var(--text-secondary); cursor:pointer;
  padding:4px 12px; border-radius:8px; border:1px solid var(--border-default);
  &:hover { border-color:var(--bili-pink-dim); color:var(--bili-pink); }
}

/* === 剖面网格 === */
.profile-grid {
  flex:1; display:grid; position:relative; z-index:1;
  grid-template-columns:2fr 1fr 1.2fr;
  grid-template-rows:1fr 1fr 1.2fr;
  gap:12px; padding:12px 16px; overflow:hidden;
}
.profile-hot, .profile-up {
  grid-template-columns:2fr 1fr 1fr;
  grid-template-rows:1fr 1fr;
}

.cell { display:flex; flex-direction:column; overflow:hidden; }
.cell-dpm { grid-row:1; grid-column:1; }
.cell-sentiment { grid-row:1; grid-column:2; }
.cell-hot { grid-row:1; grid-column:3; }
.cell-wordcloud { grid-row:2; grid-column:1/3; }
.cell-heatmap { grid-row:3; grid-column:1/3; }
.cell-health { grid-row:2/4; grid-column:3; }

.cell-head {
  display:flex; align-items:center; gap:8px;
  padding:10px 16px; border-bottom:1px solid var(--border-subtle); flex-shrink:0;
}
.cell-title { font-size:13px; font-weight:600; color:var(--text-secondary); }
.cell-subtitle { font-size:10px; color:var(--text-muted); }
.cell-badge {
  font-size:10px; font-weight:700; padding:2px 8px; border-radius:4px;
  &.live { color:var(--sentiment-positive); background:rgba(16,185,129,0.08); }
  &.alarm { color:var(--sentiment-negative); background:rgba(239,68,68,0.08); }
}
.pulse-dot { position:relative;
  &::before{content:'';position:absolute;left:4px;top:4px;width:5px;height:5px;border-radius:50%;background:var(--sentiment-positive);animation:indicator-breathe 2s ease-in-out infinite;}
}
.cell-body { flex:1; overflow:hidden; }
.scroll { overflow-y:auto; padding:4px 8px; }

/* === 排行项 === */
.rank-row {
  display:flex; align-items:center; gap:8px;
  padding:6px 10px; border-radius:8px;
  transition:all 0.2s ease;
  animation:fade-in-up 0.3s ease both;
  &:hover { background:var(--bg-hover); transform:translateX(3px); }
}
.rank-num {
  width:22px; height:22px; border-radius:6px;
  display:flex; align-items:center; justify-content:center;
  font-size:11px; font-weight:700; background:#F3F4F6; color:var(--text-muted); flex-shrink:0;
  &.top { background:rgba(251,114,153,0.1); color:var(--bili-pink); }
  &.t-a { background:rgba(16,185,129,0.1); color:var(--sentiment-positive); }
  &.t-b { background:rgba(245,158,11,0.1); color:var(--sentiment-warning); }
  &.t-c { background:rgba(239,68,68,0.1); color:var(--sentiment-negative); }
}
.rank-name { flex:1; font-size:12px; color:var(--text-primary); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.rank-val { font-size:12px; font-weight:600; flex-shrink:0; }
.health-track { width:60px; height:4px; background:#F3F4F6; border-radius:2px; overflow:hidden; }
.health-fill { height:100%; border-radius:2px; transition:width 0.8s cubic-bezier(0.22,0.61,0.36,1); }

/* === 报警 (extracted to AlarmList.vue) === */

/* === Toast === */
.toast-stack { position:fixed; top:64px; right:16px; z-index:100; display:flex; flex-direction:column; gap:8px; max-width:320px; }
.toast { padding:14px 18px; min-width:280px; cursor:pointer; border-left:4px solid var(--bili-pink); border-radius:var(--radius-md); }
.t-critical { border-left-color:var(--alarm-critical); box-shadow:0 4px 20px rgba(239,68,68,0.12); }
.t-high { border-left-color:var(--alarm-high); }
.toast-grade { font-size:10px; font-weight:700; letter-spacing:2px; color:var(--text-muted); margin-bottom:4px; }
.toast-msg { font-size:13px; font-weight:500; color:var(--text-primary); margin-bottom:4px; }
.toast-sample { font-size:11px; color:var(--text-muted); font-style:italic; }
.toast-enter-active { animation:toast-in 0.35s cubic-bezier(0.22,0.61,0.36,1); }
.toast-leave-active { animation:toast-out 0.3s ease; }

.empty { text-align:center; color:var(--text-muted); padding:32px; font-size:12px; }
</style>