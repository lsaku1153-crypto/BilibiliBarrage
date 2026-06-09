<template>
  <div class="alarm-list">
    <div v-for="(a, i) in items" :key="a.id || i" class="alarm-row" :class="'sev-' + sevKey(a)" :style="{ animationDelay: `${i * delay}s` }">
      <span class="alarm-badge" :class="'badge-' + sevKey(a)">{{ a.severity || a.level || 'LOW' }}</span>
      <span class="alarm-body">{{ a.alarm_msg || a.message || a.msg || a.video_title || a.title || '未知' }}</span>
      <span class="alarm-time">{{ formatTime(a.alarm_time || a.time || a.created_at) }}</span>
    </div>
    <div v-if="!items.length" class="empty-state">{{ emptyText }}</div>
  </div>
</template>

<script setup>
defineProps({
  items: { type: Array, default: () => [] },
  delay: { type: Number, default: 0.06 },
  emptyText: { type: String, default: '暂无报警' }
})

function sevKey(a) { return ((a.severity || a.level || 'low') + '').toLowerCase() }
function formatTime(t) {
  if (!t) return ''
  try { const d = new Date(t); if (!isNaN(d)) return d.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit' }) } catch {}
  return String(t).slice(-8)
}
</script>

<style scoped>
.alarm-list { display: flex; flex-direction: column; }
.alarm-row {
  display: flex; align-items: center; gap: 8px;
  padding: 7px 12px; border-radius: 8px; margin-bottom: 2px;
  border-left: 3px solid transparent;
  transition: all 0.2s ease;
  animation: fade-in-up 0.35s ease both;
}
.alarm-row:hover { background: var(--bg-hover); transform: translateX(2px); }
.sev-critical { border-left-color: var(--alarm-critical); }
.sev-high { border-left-color: var(--alarm-high); }
.sev-medium { border-left-color: var(--alarm-medium); }
.sev-low { border-left-color: var(--alarm-low); }
.alarm-badge { font-size: 9px; font-weight: 700; padding: 1px 6px; border-radius: 4px; flex-shrink: 0; }
.badge-critical { background: rgba(239,68,68,0.1); color: var(--alarm-critical); animation: alarm-pulse 2s ease-in-out infinite; }
.badge-high { background: rgba(245,158,11,0.1); color: var(--alarm-high); }
.badge-medium { background: rgba(59,130,246,0.1); color: var(--alarm-medium); }
.badge-low { background: rgba(148,163,184,0.1); color: var(--alarm-low); }
.alarm-body { flex: 1; font-size: 11px; color: var(--text-primary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.alarm-time { font-size: 10px; color: var(--text-muted); flex-shrink: 0; font-family: "JetBrains Mono", monospace; }
.empty-state { text-align: center; color: var(--text-muted); padding: 24px 0; font-size: 12px; }
</style>
