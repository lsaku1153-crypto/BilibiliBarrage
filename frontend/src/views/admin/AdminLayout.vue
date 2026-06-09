<template>
  <div class="admin-layout">
    <Sidebar />
    <div class="admin-main">
      <Header />
      <div class="admin-content">
        <router-view v-slot="{ Component }">
          <Transition name="page" mode="out-in">
            <component :is="Component" />
          </Transition>
        </router-view>
      </div>
    </div>
  </div>
</template>

<script setup>
import Sidebar from '@/components/layout/Sidebar.vue'
import Header from '@/components/layout/Header.vue'
</script>

<style scoped>
.admin-layout { display: flex; height: 100vh; }
.admin-main { flex: 1; display: flex; flex-direction: column; overflow: hidden; }
.admin-content { flex: 1; overflow-y: auto; padding: 20px; }
</style>
