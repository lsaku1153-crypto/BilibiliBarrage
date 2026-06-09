<template>
  <div ref="chartRef" class="chart-container"></div>
</template>

<script setup>
import { ref, onMounted, onUnmounted, watch } from 'vue'
import * as echarts from 'echarts'

const props = defineProps({
  data: { type: Array, default: () => [] },
  height: { type: Number, default: 280 }
})

const chartRef = ref(null)
let chart = null, ro = null

function initChart() {
  if (!chartRef.value) return
  chart = echarts.init(chartRef.value)
  chart.setOption({
    backgroundColor: 'transparent',
    animationDuration: 800,
    tooltip: { trigger: 'axis' },
    legend: {
      data: ['正向', '中性', '负向'],
      textStyle: { color: '#475569', fontSize: 10 },
      top: 0
    },
    grid: { top: 28, right: 16, bottom: 20, left: 44 },
    xAxis: {
      type: 'category', data: [],
      axisLabel: { color: '#475569', fontSize: 10 }
    },
    yAxis: {
      type: 'value',
      axisLabel: { color: '#475569', fontSize: 10 },
      splitLine: { lineStyle: { color: 'rgba(255,255,255,0.04)' } }
    },
    series: [
      { name: '正向', type: 'line', data: [], smooth: true, symbol: 'none', lineStyle: { color: '#10B981', width: 2 }, areaStyle: { color: 'rgba(16,185,129,0.12)' } },
      { name: '中性', type: 'line', data: [], smooth: true, symbol: 'none', lineStyle: { color: '#64748B', width: 2 } },
      { name: '负向', type: 'line', data: [], smooth: true, symbol: 'none', lineStyle: { color: '#EF4444', width: 2 }, areaStyle: { color: 'rgba(239,68,68,0.12)' } }
    ]
  })
}

function updateChart(data) {
  if (!chart) return
  const sorted = [...data].sort((a, b) => {
    const da = new Date(a.stat_date || a.date_val || a.record_date || 0)
    const db = new Date(b.stat_date || b.date_val || b.record_date || 0)
    return da - db
  })
  const dates = sorted.map(d => {
    const dt = new Date(d.stat_date || d.date_val || d.record_date || '')
    return isNaN(dt) ? String(d.stat_date || '').slice(0, 10) : dt.toISOString().slice(0, 10)
  })
  const positive = sorted.map(d => +(d.positive_ratio || 0) * 100)
  const neutral = sorted.map(d => +(d.neutral_ratio || 0) * 100)
  const negative = sorted.map(d => +(d.negative_ratio || 0) * 100)
  chart.setOption({
    xAxis: { data: dates },
    series: [
      { data: positive },
      { data: neutral },
      { data: negative }
    ]
  })
}

watch(() => props.data, updateChart, { deep: true, immediate: true })

onMounted(() => {
  initChart()
  updateChart(props.data)
  ro = new ResizeObserver(() => chart?.resize())
  ro.observe(chartRef.value)
})
onUnmounted(() => { ro?.disconnect(); chart?.dispose() })
</script>

<style scoped>
.chart-container { width: 100%; height: 100%; }
</style>
