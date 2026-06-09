<template>
  <div class="ranking-list">
    <div v-for="(item, i) in items" :key="item.id || i" class="rank-row" :style="{ animationDelay: `${i * delay}s` }">
      <span class="rank-num" :class="rankClass(i)">{{ i + 1 }}</span>
      <span class="rank-name">{{ item.name || item.label }}</span>
      <template v-if="mode === 'bar'">
        <div class="rank-bar-track">
          <div class="rank-bar-fill" :style="{ width: barWidth(item), background: barColor(item) }"></div>
        </div>
      </template>
      <span class="rank-val" :class="valClass(item)" :style="{ color: barColor ? barColor(item) : '' }">{{ item.value }}</span>
    </div>
    <div v-if="!items.length" class="empty-state">{{ emptyText }}</div>
  </div>
</template>

<script setup>
const props = defineProps({
  items: { type: Array, default: () => [] },
  mode: { type: String, default: 'value' },
  delay: { type: Number, default: 0.05 },
  emptyText: { type: String, default: '暂无数据' },
  topN: { type: Number, default: 3 },
  barWidth: { type: Function, default: () => '0%' },
  barColor: { type: Function, default: null },
  valClass: { type: Function, default: () => '' }
})

function rankClass(i) {
  if (i < props.topN) return 'top'
  return ''
}
</script>

<style scoped>
.ranking-list { display: flex; flex-direction: column; }
.rank-row {
  display: flex; align-items: center; gap: 8px;
  padding: 6px 10px; border-radius: 8px;
  transition: all 0.2s ease;
  animation: fade-in-up 0.3s ease both;
}
.rank-row:hover { background: var(--bg-hover); transform: translateX(3px); }
.rank-num {
  width: 22px; height: 22px; border-radius: 6px;
  display: flex; align-items: center; justify-content: center;
  font-size: 11px; font-weight: 700;
  background: #F3F4F6; color: var(--text-muted); flex-shrink: 0;
}
.rank-num.top { background: rgba(251,114,153,0.1); color: var(--bili-pink); }
.rank-name { flex: 1; font-size: 12px; color: var(--text-primary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.rank-val { font-size: 12px; font-weight: 600; flex-shrink: 0; }
.rank-bar-track { width: 60px; height: 4px; background: #F3F4F6; border-radius: 2px; overflow: hidden; }
.rank-bar-fill { height: 100%; border-radius: 2px; transition: width 0.8s cubic-bezier(0.22,0.61,0.36,1); }
.empty-state { text-align: center; color: var(--text-muted); padding: 24px 0; font-size: 12px; }
</style>
