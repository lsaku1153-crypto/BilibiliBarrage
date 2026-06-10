<template>
  <div ref="chartRef" class="chart-container"></div>
</template>

<script setup>
import { ref, onMounted, onUnmounted, watch } from 'vue'
import * as echarts from 'echarts'

const props = defineProps({ data: { type: Array, default: () => [] }, loading: { type: Boolean, default: false } })
const emit = defineEmits(['segment-click'])

const chartRef = ref(null)
let chart = null
let ro = null

// 从极光绿到霓虹珊瑚的平滑渐变
const heatGradient = ['#EF4444', '#F87171', '#F59E0B', '#64748B', '#34D399', '#10B981', '#059669']

function initChart() {
  if (!chartRef.value) return
  chart = echarts.init(chartRef.value)
  chart.setOption({
    tooltip: {
      position: function(pos,params,dom,rect,size){var x=pos[0];var th=size.contentSize[1]||60;var y=pos[1]-th-12;if(y<10){y=pos[1]+18}if(x+180>size.viewSize[0]){x=size.viewSize[0]-185}if(x<5){x=5}return[x,y]},
      backgroundColor: 'rgba(17,24,39,0.95)',
      borderColor: 'rgba(99,102,241,0.3)',
      textStyle: { color: '#F1F5F9', fontSize: 12 }
    },
    grid: { top: 8, right: 20, bottom: 36, left: 72 },
    xAxis: {
      type: 'category', data: [],
      splitArea: { show: true },
      axisLine: { lineStyle: { color: 'rgba(148,163,184,0.2)' } },
      axisLabel: { color: '#475569', fontSize: 10 }
    },
    yAxis: {
      type: 'category', data: [],
      splitArea: { show: true },
      axisLine: { lineStyle: { color: 'rgba(148,163,184,0.2)' } },
      axisLabel: { color: '#475569', fontSize: 10, width: 80, overflow: 'truncate' }
    },
    visualMap: { show: false, min: -1, max: 1, inRange: { color: ['#EF4444','#64748B','#10B981'] } },
    series: [{
      type: 'heatmap', data: [],
      label: { show: false },
      emphasis: {
        itemStyle: {
          shadowBlur: 12,
          shadowColor: 'rgba(99,102,241,0.6)',
          borderColor: '#fff',
          borderWidth: 1
        }
      }
    }]
  })
  chart.on('click', function (params) {
    if (params.data && params.data.value && params.data.value[1]) {
      emit('segment-click', { videoId: params.data.value[0], timeSegment: params.data.value[1] })
    }
  })
}

function updateChart(data) {
  console.log('[Heatmap updateChart] called, data.length='+(data||[]).length, 'chart=',!!chart)
  if (!chart || !chartRef.value) return
  if (!data || !data.length) {
    chart.setOption({ xAxis: { data: [] }, yAxis: { data: [] }, series: [{ data: [] }] })
    return
  }

  // Helper: shorten video title for display
  function shortTitle(title) {
    if (!title) return ''
    // Remove bracket prefixes like 【xxx】
    var s = title.replace(/^【[^】]*】/g, '').replace(/\[[^\]]*\]/g, '').trim()
    if (s.length > 10) s = s.substring(0, 8) + '..'
    return s || title.substring(0, 8)
  }

  // Build time segments and video list
  let timeSegments = []
  let seenTimes = {}
  data.forEach(function (d) {
    let raw = d.video_time_start; if (raw === null || raw === undefined || raw === '') raw = d.window_start || d.time || ''
    let t = ''; try { const dt = new Date(raw); if (!isNaN(dt)) t = dt.toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',hour12:false}) } catch { t = String(raw).slice(0,10) }
    if (!t) t = String(raw).slice(0, 10)
    if (!seenTimes[t]) { seenTimes[t] = true; timeSegments.push(t) }
  })
  timeSegments.sort()

  // Map: shortTitle -> fullTitle
  let titleMap = {}
  let videos = []
  let seenVids = {}
  data.forEach(function (d) {
    var full = d.video_title || d.video_id || ''
    var short = shortTitle(full)
    if (!titleMap[short]) { titleMap[short] = full }
    if (!seenVids[short]) { seenVids[short] = true; videos.push(short) }
  })
  videos = videos.slice(0, 12)

  // Helper: map sentiment score to color from heatGradient
  function scoreToColor(score) {
    var s = Math.max(-1, Math.min(1, score))
    var idx = Math.round((s + 1) / 2 * (heatGradient.length - 1))
    idx = Math.max(0, Math.min(heatGradient.length - 1, idx))
    return heatGradient[idx]
  }

  // Build heatData with per-cell itemStyle color
  let heatData = data.map(function (d) {
    var timeStr = (function(){
      var raw = d.video_time_start
      if (raw === null || raw === undefined || raw === '') raw = d.window_start || d.time || ''
      var t = ''
      try { var dt = new Date(raw); if (!isNaN(dt)) t = dt.toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',hour12:false}) } catch(e) { t = String(raw).slice(0,10) }
      return t || String(raw).slice(0, 10)
    })()
    var fullTitle = d.video_title || d.video_id || ''
    var short = shortTitle(fullTitle)
    var score = parseFloat(d.sentiment_index||d.sentiment_score||d.score||0)
    if (score > 1) score = (score - 50) / 50
    score = parseFloat(score.toFixed(3))
    return {
      value: [timeStr, short, score],
      itemStyle: { color: scoreToColor(score), borderRadius: 3 }
    }
  })

  // Build color legend data
  var legendData = heatGradient.map(function(c, i) {
    var val = (-1 + i / (heatGradient.length - 1) * 2).toFixed(1)
    return { color: c, label: val }
  })

  console.log('[Heatmap updateChart] timeSegments='+timeSegments.length+' videos='+videos.length+' heatData='+heatData.length+' firstColor='+scoreToColor((heatData[0]||{}).value?.[2]||0))

  chart.setOption({
    tooltip: {
      position: function(pos,params,dom,rect,size){var x=pos[0];var th=size.contentSize[1]||60;var y=pos[1]-th-12;if(y<10){y=pos[1]+18}if(x+180>size.viewSize[0]){x=size.viewSize[0]-185}if(x<5){x=5}return[x,y]},
      backgroundColor: 'rgba(17,24,39,0.95)',
      borderColor: 'rgba(99,102,241,0.3)',
      textStyle: { color: '#F1F5F9', fontSize: 12 },
      formatter: function (p) {
        var v = p.data && p.data.value ? p.data.value : p.data
        var full = titleMap[v[1]] || v[1] || ''
        return '<b>' + full + '</b><br/>时段: ' + (v[0]||'') + '<br/>情感指数: ' + ((v[2]||0).toFixed(3)) + '<br/><span style="font-size:10px;color:#94A3B8">' + (v[2] > 0.3 ? '🟢 正向' : v[2] < -0.3 ? '🔴 负向' : '⚪ 中性') + '</span>'
      }
    },
    grid: { top: 24, right: 60, bottom: 48, left: 116 },
    xAxis: {
      type: 'category', data: timeSegments,
      splitArea: { show: true, areaStyle: { color: ['rgba(255,255,255,0.015)', 'rgba(255,255,255,0)'] } },
      axisLine: { lineStyle: { color: 'rgba(148,163,184,0.25)' } },
      axisLabel: { color: '#475569', fontSize: 10, rotate: 0 },
      name: '时间窗口',
      nameTextStyle: { color: '#475569', fontSize: 10, padding: [8,0,0,0] }
    },
    yAxis: {
      type: 'category', data: videos,
      splitArea: { show: true, areaStyle: { color: ['rgba(255,255,255,0)', 'rgba(255,255,255,0.015)'] } },
      axisLine: { lineStyle: { color: 'rgba(148,163,184,0.25)' } },
      axisLabel: { color: '#1E293B', fontSize: 11, width: 100, overflow: 'truncate', fontWeight: 500 },
      name: '视频',
      nameTextStyle: { color: '#475569', fontSize: 10, padding: [0,0,0,0] }
    },
    visualMap: {
      show: true,
      min: -1, max: 1,
      orient: 'horizontal', left: 'center', bottom: 4,
      inRange: { color: heatGradient },
      text: ['正向 +1', '负向 -1'],
      textStyle: { color: '#475569', fontSize: 10 },
      itemWidth: 14, itemHeight: 8,
      calculable: false
    },
    series: [{
      type: 'heatmap', data: heatData,
      label: { show: false },
      itemStyle: { borderWidth: 1, borderColor: 'rgba(15,23,42,0.8)', borderRadius: 2 },
      emphasis: {
        itemStyle: {
          shadowBlur: 14,
          shadowColor: 'rgba(129,140,248,0.7)',
          borderColor: '#E2E8F0',
          borderWidth: 2,
          borderRadius: 3
        },
        label: {
          show: true,
          formatter: function(p) { var v = p.data.value||p.data; return (v[2]||0).toFixed(2) },
          color: '#1E293B',
          fontSize: 10,
          fontWeight: 'bold'
        }
      }
    }]
  })
}

watch(function () { return props.data }, updateChart, { deep: true, immediate: true })

onMounted(function () {
  initChart()
  updateChart(props.data)
  ro = new ResizeObserver(function () { if (chart) chart.resize() })
  ro.observe(chartRef.value)
})
onUnmounted(function () { ro?.disconnect(); chart?.dispose() })
</script>

<style scoped>
.chart-container { width: 100%; height: 100%;
  background: linear-gradient(160deg, rgba(251,114,153,0.05) 0%, rgba(15,23,42,0.25) 40%, rgba(35,173,229,0.04) 100%);
  border-radius: 8px;; min-height: 260px; }
</style>
