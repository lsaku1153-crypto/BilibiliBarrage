<template>
  <el-menu :default-active="activeRoute" router class="sidebar-menu"
    :background-color="`var(--bg-surface)`" text-color="var(--text-secondary)" active-text-color="var(--bili-pink)">
    <div class="sidebar-logo">
      <span class="neon-text">B站舆情</span>
    </div>

    <el-menu-item index="/dashboard">
      <el-icon><DataAnalysis /></el-icon>
      <span>监控大屏</span>
    </el-menu-item>

    <el-sub-menu index="opinion" v-if="canViewOpinion">
      <template #title>
        <el-icon><TrendCharts /></el-icon>
        <span>舆情分析</span>
      </template>
      <el-menu-item index="/opinion/realtime">实时情感分析</el-menu-item>
      <el-menu-item index="/opinion/report">离线报表中心</el-menu-item>
      <el-menu-item index="/opinion/recommend">推荐视频</el-menu-item>
    </el-sub-menu>

    <el-sub-menu index="admin" v-if="authStore.hasPermission('user:manage')">
      <template #title>
        <el-icon><Setting /></el-icon>
        <span>系统管理</span>
      </template>
      <el-menu-item index="/admin/users">用户管理</el-menu-item>
      <el-menu-item index="/admin/audit" v-if="authStore.hasPermission('audit:read')">审计日志</el-menu-item>
    </el-sub-menu>
  </el-menu>
</template>

<script setup>
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import { useAuthStore } from '@/store/auth'

const route = useRoute()
const authStore = useAuthStore()
const activeRoute = computed(() => route.path)
const canViewOpinion = computed(() =>
  authStore.hasPermission('sentiment:view_own') || authStore.hasPermission('sentiment:view_all')
)
</script>

<style scoped>
.sidebar-menu {
  height: 100%;
  border-right: 1px solid var(--border-dim);
}
.sidebar-logo {
  height: 56px;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 18px;
  font-weight: bold;
  letter-spacing: 3px;
  border-bottom: 1px solid var(--border-dim);
}
</style>
