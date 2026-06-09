<template>
  <div class="login-scene bg-gradient-soft">
    <!-- 装饰圆 -->
    <div class="deco-circle c1"></div>
    <div class="deco-circle c2"></div>
    <div class="deco-circle c3"></div>
    <!-- 网格背景 -->
    <div class="grid-bg"></div>

    <div class="login-card card-glass fade-in-up">
      <!-- 品牌 -->
      <div class="brand">
        <div class="brand-mark">
          <div class="brand-ring glow-ring">
            <svg width="48" height="48" viewBox="0 0 48 48" fill="none">
              <rect x="4" y="4" width="40" height="40" rx="14" stroke="url(#lg)" stroke-width="2.5"/>
              <path d="M16 32V14l10 12V14" stroke="url(#lg)" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/>
              <defs><linearGradient id="lg" x1="0" y1="0" x2="48" y2="48"><stop stop-color="#FB7299"/><stop offset="1" stop-color="#23ADE5"/></linearGradient></defs>
            </svg>
          </div>
        </div>
        <h1 class="brand-name text-reveal" style="animation-delay:0.15s">B站弹幕舆情</h1>
        <p class="brand-sub text-reveal" style="animation-delay:0.3s">Real-time Sentiment Intelligence</p>
      </div>

      <!-- 表单 -->
      <div class="form-area">
        <el-form ref="formRef" :model="form" :rules="rules" @keyup.enter="handleLogin">
          <div class="field">
            <label class="field-label">账号</label>
            <el-input v-model="form.username" placeholder="admin" size="large" />
          </div>
          <div class="field">
            <label class="field-label">密码</label>
            <el-input v-model="form.password" type="password" placeholder="········" size="large" show-password />
          </div>
          <button class="btn-primary btn-ripple" :disabled="loading" @click.prevent="handleLogin">
            <template v-if="!loading">登 录</template>
            <span v-else class="spinner"></span>
          </button>
        </el-form>
      </div>

      <p class="hint">默认凭证 admin / admin123</p>
    </div>
  </div>
</template>

<script setup>
import { ref, reactive } from 'vue'
import { useRouter } from 'vue-router'
import { useAuthStore } from '@/store/auth'
import { ElMessage } from 'element-plus'

const router = useRouter()
const authStore = useAuthStore()
const formRef = ref(null)
const loading = ref(false)

const form = reactive({ username: 'admin', password: '' })
const rules = {
  username: [{ required: true, message: '请输入用户名', trigger: 'blur' }],
  password: [{ required: true, message: '请输入密码', trigger: 'blur' }]
}

async function handleLogin() {
  if (!formRef.value) return
  try {
    await formRef.value.validate()
  } catch {
    return
  }
  loading.value = true
  try {
    await authStore.login(form.username, form.password)
    await authStore.fetchMe()
    ElMessage.success('鉴权通过')
    router.push('/boot')
  } catch {
    ElMessage.error('凭证无效')
  } finally {
    loading.value = false
  }
}
</script>

<style scoped lang="scss">
.login-scene {
  width: 100vw; height: 100vh;
  display: flex; align-items: center; justify-content: center;
  overflow: hidden; position: relative;
}
.grid-bg {
  position: absolute; inset: 0;
  background-image:
    linear-gradient(rgba(251,114,153,0.03) 1px, transparent 1px),
    linear-gradient(90deg, rgba(251,114,153,0.03) 1px, transparent 1px);
  background-size: 60px 60px;
  animation: grid-shift 20s linear infinite;
}
@keyframes grid-shift {
  0% { background-position: 0 0, 0 0; }
  100% { background-position: 60px 60px, 60px 60px; }
}
.deco-circle {
  position: absolute; border-radius: 50%; filter: blur(90px); opacity: 0.13;
}
.c1 {
  width: 550px; height: 550px;
  background: radial-gradient(circle, var(--bili-pink), transparent 70%);
  top: -120px; right: -80px;
  animation: float-orb 14s ease-in-out infinite;
}
.c2 {
  width: 420px; height: 420px;
  background: radial-gradient(circle, var(--bili-blue), transparent 70%);
  bottom: -90px; left: -60px;
  animation: float-orb 16s ease-in-out infinite reverse;
}
.c3 {
  width: 200px; height: 200px;
  background: radial-gradient(circle, rgba(16,185,129,0.6), transparent 70%);
  top: 40%; left: 55%;
  animation: float-orb 12s ease-in-out infinite 3s;
  filter: blur(60px);
}
@keyframes float-orb {
  0%, 100% { transform: translate(0,0) scale(1); }
  33% { transform: translate(25px,-15px) scale(1.08); }
  66% { transform: translate(-15px,10px) scale(0.95); }
}

.login-card {
  position: relative; z-index: 1;
  width: 420px; padding: 44px 40px 36px;
  border-radius: var(--radius-xl);
}

.brand { text-align: center; margin-bottom: 28px; }
.brand-mark { margin-bottom: 14px; }
.brand-ring {
  width: 64px; height: 64px; margin: 0 auto;
  display: flex; align-items: center; justify-content: center;
  border-radius: 50%;
}
.brand-name {
  font-size: 28px; font-weight: 800;
  background: linear-gradient(135deg, var(--bili-pink), var(--bili-blue));
  -webkit-background-clip: text; -webkit-text-fill-color: transparent;
  background-clip: text;
  letter-spacing: 4px;
}
.brand-sub {
  font-size: 12px; color: var(--text-muted);
  letter-spacing: 2px; margin-top: 4px;
}

.form-area { display: flex; flex-direction: column; gap: 16px; }
.field { display: flex; flex-direction: column; gap: 5px; }
.field-label {
  font-size: 12px; font-weight: 600; color: var(--text-secondary);
  letter-spacing: 1px;
}
.field :deep(.el-input__wrapper) {
  border-radius: 12px !important; padding: 4px 16px !important;
}

.btn-primary {
  width: 100%; height: 48px; margin-top: 8px;
  border: none; border-radius: 14px;
  background: linear-gradient(135deg, var(--bili-pink), #E8618A);
  color: #fff; font-size: 16px; font-weight: 700;
  letter-spacing: 6px; cursor: pointer;
  transition: transform 0.25s cubic-bezier(0.22,0.61,0.36,1), box-shadow 0.35s;
  &:hover:not(:disabled) {
    transform: translateY(-2px);
    box-shadow: 0 10px 35px rgba(251,114,153,0.4);
  }
  &:active:not(:disabled) { transform: scale(0.96); }
  &:disabled { opacity: 0.5; cursor: not-allowed; }
}
.spinner {
  display: inline-block; width: 20px; height: 20px;
  border: 2px solid rgba(255,255,255,0.3);
  border-top-color: #fff; border-radius: 50%;
  animation: spin-slow 0.6s linear infinite;
}

.hint {
  text-align: center; color: var(--text-muted);
  font-size: 12px; margin-top: 24px;
}
</style>