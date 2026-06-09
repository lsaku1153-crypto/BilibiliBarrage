<template><div ref="chartRef" class="chart-container"></div></template>
<script setup>
import { ref, onMounted, onUnmounted, watch } from 'vue'
import * as echarts from 'echarts'
const props = defineProps({ data: { type: Object, default: null } })
const chartRef = ref(null); let chart = null, ro = null
function initChart() {
  if(!chartRef.value) return
  chart = echarts.init(chartRef.value)
  chart.setOption({
    series:[{type:'pie',radius:['58%','78%'],center:['50%','50%'],label:{show:false},emphasis:{scaleSize:6},data:[{name:'正向',value:0,itemStyle:{color:'#10B981'}},{name:'中性',value:0,itemStyle:{color:'#9CA3AF'}},{name:'负向',value:0,itemStyle:{color:'#EF4444'}}]}],
    graphic:[{type:'text',left:'center',top:'36%',style:{text:'0%',fontSize:26,fontWeight:700,fill:'#10B981'}},{type:'text',left:'center',top:'56%',style:{text:'正向情感',fontSize:11,fill:'#9CA3AF'}}]
  })
}
function updateChart(data) {
  if(!chart||!data) return
  const t=(data.positive_count||0)+(data.neutral_count||0)+(data.negative_count||0)||1
  const p=data.positive_ratio!=null?+(data.positive_ratio*100).toFixed(1):+(data.positive_count/t*100).toFixed(1)
  const n=data.neutral_ratio!=null?+(data.neutral_ratio*100).toFixed(1):+(data.neutral_count/t*100).toFixed(1)
  const neg=Math.max(0,+(100-p-n).toFixed(1))
  chart.setOption({series:[{data:[{name:'正向',value:Math.max(p,0.1)},{name:'中性',value:Math.max(n,0.1)},{name:'负向',value:Math.max(neg,0.1)}]}],graphic:[{style:{text:p+'%'}}]})
}
watch(()=>props.data,updateChart,{deep:true,immediate:true})
onMounted(()=>{initChart();updateChart(props.data);ro=new ResizeObserver(()=>chart?.resize());ro.observe(chartRef.value)})
onUnmounted(()=>{ro?.disconnect();chart?.dispose()})
</script>
<style scoped>.chart-container{width:100%;height:100%}</style>