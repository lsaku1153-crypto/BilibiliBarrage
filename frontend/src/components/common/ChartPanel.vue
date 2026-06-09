<template>
  <div class="glass-panel chart-panel">
    <div class="scan-line-overlay"></div>
    <h3 class="panel-title">
      <slot name="title">{{ title }}</slot>
    </h3>
    <div class="panel-body" :class="{ 'panel-plain': plain }" :style="{ height: height + 'px' }">
      <slot />
    </div>
  </div>
</template>

<script setup>
defineProps({
  title: { type: String, default: '' },
  height: { type: Number, default: 280 },
  plain: { type: Boolean, default: false }
})
</script>

<style scoped>
.chart-panel {
  padding: 12px;
  position: relative;
  overflow: hidden;
}
.panel-title {
  font-size: 14px; color: var(--text-secondary);
  margin-bottom: 4px;
  position: relative; z-index: 1;
  display: flex; align-items: center; gap: 8px;
}
.panel-body {
  background: linear-gradient(160deg, rgba(251,114,153,0.05) 0%, rgba(15,23,42,0.25) 40%, rgba(35,173,229,0.04) 100%);
  border-radius: 8px;
  width: 100%;
  position: relative; z-index: 1;
}
.panel-plain {
  background: transparent !important;
}
</style>
