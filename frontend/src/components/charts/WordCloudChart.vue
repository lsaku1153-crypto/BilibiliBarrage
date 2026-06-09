<template><div ref="chartRef" class="chart-container"></div></template>
<script setup>
import { ref, onMounted, onUnmounted, watch } from 'vue'
import * as echarts from 'echarts'
import 'echarts-wordcloud'
const props = defineProps({ data: { type: Array, default: () => [] } })
const chartRef = ref(null); let chart = null, ro = null
var C={POSITIVE:'#FDA4AF',NEUTRAL:'#7DD3FC',NEGATIVE:'#F9A8D4'};var G=['#F9A8D4','#E9D5FF','#C4B5FD','#A5B4FC','#93C5FD','#BAE6FD','#7DD3FC','#FDA4AF']
function initChart() {
  if(!chartRef.value) return
  chart = echarts.init(chartRef.value)
  chart.setOption({backgroundColor:'transparent',series:[{type:'wordCloud',shape:'circle',sizeRange:[14,48],rotationRange:[-20,20],rotationStep:15,gridSize:8,drawOutOfBound:false,layoutAnimation:true,textStyle:{fontFamily:'PingFang SC,Microsoft YaHei,sans-serif',fontWeight:'bold'},data:[]}]})
}
function updateChart(data) {
  if(!chart) return
  chart.setOption({series:[{data:(data||[]).map(w=>({name:w.keyword||w.word||'',value:w.frequency||w.count||1,textStyle:{color:C[w.sentiment_label]||G[Math.floor(Math.random()*G.length)]}}))}]})
}
watch(()=>props.data,updateChart,{deep:true,immediate:true})
onMounted(()=>{initChart();updateChart(props.data);ro=new ResizeObserver(()=>chart?.resize());ro.observe(chartRef.value)})
onUnmounted(()=>{ro?.disconnect();chart?.dispose()})
</script>
<style scoped>.chart-container{width:100%;height:100%}</style>