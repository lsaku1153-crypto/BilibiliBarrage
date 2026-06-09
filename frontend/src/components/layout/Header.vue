<template>
  <header class="admin-header">
    <div class="header-breadcrumb">
      <span class="neon-text">B站舆情</span>
      <span class="separator">/</span>
      <span>{{ pageTitle }}</span>
    </div>
    <div class="header-actions">
      <el-dropdown @command="handleCommand">
        <span class="user-info">{{ authStore.user?.username }} ▼</span>
        <template #dropdown>
          <el-dropdown-item command="dashboard">监控大屏</el-dropdown-item>
          <el-dropdown-item command="logout">退出登录</el-dropdown-item>
        </template>
      </el-dropdown>
    </div>
  </header>
</template>

<script setup>
import { computed } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useAuthStore } from '@/store/auth'

const route = useRoute()
const router = useRouter()
const authStore = useAuthStore()
const pageTitle = computed(() => route.meta?.title || '')
function handleCommand(cmd) {
  if (cmd === 'dashboard') router.push('/dashboard')
  else if (cmd === 'logout') { authStore.logout(); router.push('/login') }
}
</script>

<style scoped>
.admin-header {
  height: 56px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 24px;
  background: var(--bg-panel);
  border-bottom: 1px solid var(--border-dim);
}
.header-breadcrumb {
  display: flex; align-items: center; gap: 8px;
  font-size: 14px; color: var(--text-secondary);
}
.separator { color: var(--text-muted); }
.user-info { color: var(--text-secondary); cursor: pointer; font-size: 13px; &:hover { color: var(--primary); } }
</style>
