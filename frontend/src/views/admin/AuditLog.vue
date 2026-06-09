<template>
  <div class="page-container">
    <h2 class="page-title">审计日志</h2>
    <el-table :data="logs" stripe class="data-table" v-loading="loading">
      <el-table-column prop="id" label="ID" width="60" />
      <el-table-column prop="action" label="操作" width="160" />
      <el-table-column prop="user_id" label="用户ID" width="80" />
      <el-table-column prop="detail" label="详情" />
      <el-table-column prop="created_at" label="时间" width="180" />
    </el-table>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import api from '@/utils/axios'

const logs = ref([])
const loading = ref(false)
onMounted(async () => {
  loading.value = true
  try { const { data } = await api.get('/admin/audit-logs'); logs.value = data.data?.items || [] }
  catch { /* */ } finally { loading.value = false }
})
</script>
