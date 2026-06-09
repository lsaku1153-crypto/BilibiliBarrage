<template><div ref="chartRef" class="chart-container"></div></template>
<script setup>
import { ref, onMounted, onUnmounted, watch } from 'vue'
import * as echarts from 'echarts'
const props = defineProps({ data: { type: Array, default: () => [] } })
const chartRef = ref(null); let chart = null, ro = null, prevLen = 0
function initChart() {
  if(!chartRef.value) return
  chart = echarts.init(chartRef.value)
  chart.setOption({
    animationDuration:800, animationDurationUpdate:2000, animationEasingUpdate:'linear',
    grid:{top:16,right:28,bottom:24,left:52},
    xAxis:{type:'category',data:[],axisLine:{lineStyle:{color:'rgba(148,163,184,0.3)'}},axisLabel:{color:'#475569',fontSize:10,fontFamily:'JetBrains Mono,monospace'}},
    yAxis:{type:'value',name:'DPM',nameTextStyle:{color:'#475569',fontSize:10},axisLabel:{color:'#475569',fontSize:10},splitLine:{lineStyle:{color:'rgba(148,163,184,0.12)'}}},
    series:[{type:'line',data:[],smooth:true,symbol:'none',symbolSize:6,sampling:'lttb',lineStyle:{color:'#FB7299',width:2.5},areaStyle:{color:new echarts.graphic.LinearGradient(0,0,0,1,[{offset:0,color:'rgba(251,114,153,0.25)'},{offset:0.5,color:'rgba(251,114,153,0.08)'},{offset:1,color:'rgba(251,114,153,0)'}])}}]
  })
}
function updateChart(data) {
  console.log('[DPM updateChart] data.length='+(data||[]).length)
  if(!chart) return
  const arr=data||[]
  // Parse date properly: ISO 8601 or MySQL format -> HH:MM:SS
  const times=arr.map(d=>{
    const t=d.window_end||d.time||''
    try{const dt=new Date(t);if(!isNaN(dt))return dt.toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false})}
    catch{}
    return String(t).slice(-8)
  }).slice(-300)
  const values=arr.map(d=>d.dpm||d.avg_dpm||0).slice(-300)
  const showSym=arr.length<10;chart.setOption({xAxis:{data:times},series:[{data:values,showSymbol:showSym,symbol:showSym?'circle':'none',symbolSize:showSym?6:0}]},{replaceMerge:prevLen>0&&times.length>prevLen?['series']:[]})
  prevLen=times.length
}
watch(()=>props.data,updateChart,{deep:true,immediate:true})
onMounted(()=>{initChart();updateChart(props.data);ro=new ResizeObserver(()=>chart?.resize());ro.observe(chartRef.value)})
onUnmounted(()=>{ro?.disconnect();chart?.dispose()})
</script>
<style scoped>.chart-container{width:100%;height:100%}</style>