<template>
  <div class="page-container">
    <h2 class="page-title">用户管理</h2>
    <el-table :data="users" stripe class="data-table" v-loading="loading">
      <el-table-column prop="id" label="ID" width="60" />
      <el-table-column prop="username" label="用户名" width="140" />
      <el-table-column prop="role" label="角色" width="100">
        <template #default="{ row }">
          <el-tag :type="roleType(row.role)" size="small">{{ row.role }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="is_active" label="状态" width="80">
        <template #default="{ row }">
          <span :class="row.is_active ? 'value-up' : 'value-down'">
            {{ row.is_active ? '启用' : '禁用' }}
          </span>
        </template>
      </el-table-column>
      <el-table-column prop="created_at" label="创建时间" />
      <el-table-column label="操作" width="140">
        <template #default="{ row }">
          <el-button size="small" type="primary" text @click="handleEdit(row)">编辑</el-button>
          <el-button size="small" type="danger" text @click="handleToggle(row)">禁用</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import api from '@/utils/axios'
import { ElMessage } from 'element-plus'

const users = ref([])
const loading = ref(false)
function roleType(role) {
  return { ADMIN: 'danger', AUDITOR: 'warning', UP: 'success', OPERATOR: 'info' }[role] || ''
}
function handleEdit(row) { ElMessage.info(`编辑用户 ${row.username} — 开发中`) }
function handleToggle(row) { ElMessage.info(`${row.is_active ? '禁用' : '启用'}用户 ${row.username} — 开发中`) }

onMounted(async () => {
  loading.value = true
  try { const { data } = await api.get('/admin/users'); users.value = data.data?.items || [] }
  catch { /* */ } finally { loading.value = false }
})
</script>

<style scoped>
.page-container { animation: fade-in 0.4s ease; }
.page-title { font-size: 18px; margin-bottom: 16px; color: var(--text-primary); }
.data-table { width: 100%; }
</style>
