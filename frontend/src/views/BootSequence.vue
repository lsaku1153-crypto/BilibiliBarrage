<template>
  <div class="boot-scene bg-gradient-soft">
    <!-- 装饰粒子 -->
    <div class="particles-container">
      <span class="particle"></span><span class="particle"></span><span class="particle"></span>
    </div>

    <div class="boot-center fade-in">
      <!-- 品牌 -->
      <div class="boot-brand">
        <div class="boot-logo-ring glow-ring">
          <svg width="64" height="64" viewBox="0 0 64 64" fill="none">
            <circle cx="32" cy="32" r="28" stroke="url(#bg2)" stroke-width="2.5" stroke-dasharray="176" stroke-dashoffset="0" class="logo-circle"/>
            <path d="M22 40V20l12 16V20" stroke="url(#bg2)" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/>
            <defs><linearGradient id="bg2" x1="0" y1="0" x2="64" y2="64"><stop stop-color="#FB7299"/><stop offset="1" stop-color="#23ADE5"/></linearGradient></defs>
          </svg>
        </div>
        <span class="boot-title gradient-text" style="font-size:36px;font-weight:800;letter-spacing:8px;">SENTINEL</span>
        <p class="boot-ver text-reveal" style="animation-delay:0.3s">Bilibili Opinion Monitor v2.0</p>
      </div>

      <!-- 进度步骤 -->
      <div class="boot-steps">
        <div v-for="(step, i) in steps" :key="i" class="boot-step" :class="{ done: i < current, active: i === current }">
          <span class="step-icon-wrapper">
            <span class="step-icon" v-if="i < current">&#10003;</span>
            <span class="step-icon step-spin" v-else-if="i === current">{{ step.icon }}</span>
            <span class="step-icon step-pending" v-else>{{ step.icon }}</span>
          </span>
          <span class="step-label">{{ step.label }}</span>
          <span class="step-bar" v-if="i === current">
            <span class="step-bar-fill"></span>
          </span>
          <span class="step-check" v-if="i < current">OK</span>
        </div>
      </div>

      <!-- 进入按钮 -->
      <Transition name="fade-up">
        <button v-if="done" class="enter-btn btn-ripple" @click="enterCockpit">
          <span>进入指挥舱</span>
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none"><path d="M5 12h14M12 5l7 7-7 7" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg>
        </button>
      </Transition>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { useOpinionStore } from '@/store/opinion'

const router = useRouter()
const opinionStore = useOpinionStore()

const steps = [
  { icon: '\u27F3', label: '建立安全通道' },
  { icon: '\u25C9', label: '接入实时数据流' },
  { icon: '\u2B21', label: '校准情感分析引擎' },
  { icon: '\u2713', label: '系统就绪' }
]
const current = ref(0)
const done = ref(false)

function enterCockpit() {
  router.push('/dashboard')
}

onMounted(async () => {
  // 预热数据
  opinionStore.fetchDPM().catch(() => {})
  opinionStore.fetchSentiment().catch(() => {})

  for (let i = 0; i < steps.length; i++) {
    await new Promise(r => setTimeout(r, i === 0 ? 700 : 900))
    current.value = i + 1
  }
  await new Promise(r => setTimeout(r, 500))
  done.value = true
})
</script>

<style scoped lang="scss">
.boot-scene {
  width: 100vw; height: 100vh;
  display: flex; align-items: center; justify-content: center;
  overflow: hidden; position: relative;
}
.boot-center {
  text-align: center; max-width: 480px; width: 100%;
  position: relative; z-index: 1;
}
.boot-brand { margin-bottom: 56px; }
.boot-logo-ring {
  width: 80px; height: 80px; margin: 0 auto 20px;
  display: flex; align-items: center; justify-content: center;
  border-radius: 50%;
  position: relative;
}
.boot-logo-ring::after {
  content: '';
  position: absolute; inset: -12px; border-radius: 50%;
  border: 2px solid transparent;
  border-top-color: rgba(251,114,153,0.5);
  border-right-color: rgba(35,173,229,0.4);
  animation: galaxy-orbit 2s linear infinite;
}
@keyframes galaxy-orbit {
  to { transform: rotate(360deg); }
}
.logo-circle {
  animation: logo-draw 1.5s ease forwards;
  stroke-dasharray: 176;
  stroke-dashoffset: 176;
}
@keyframes logo-draw {
  to { stroke-dashoffset: 0; }
}
.boot-ver {
  font-size: 12px; color: var(--text-muted);
  letter-spacing: 3px; margin-top: 8px;
}

.boot-steps {
  display: flex; flex-direction: column; gap: 16px;
  margin-bottom: 36px;
  position: relative;
}
.boot-steps::before {
  content: '';
  position: absolute; left: 17px; top: 34px; bottom: 34px;
  width: 1px;
  background: linear-gradient(to bottom, transparent, var(--bili-pink-dim), var(--bili-blue-dim), transparent);
  animation: shimmer-underline 3s ease-in-out infinite;
  background-size: 100% 200%;
}
.boot-step {
  display: flex; align-items: center; gap: 16px;
  padding: 14px 22px; border-radius: var(--radius-md);
  background: var(--bg-surface); border: 1px solid var(--border-subtle);
  transition: all 0.5s cubic-bezier(0.22, 0.61, 0.36, 1);
  opacity: 0.35;
  position: relative; overflow: hidden;

  &.active {
    opacity: 1;
    border-color: var(--bili-pink-dim);
    box-shadow: 0 0 24px rgba(251,114,153,0.12);
    animation: step-pulse 2s ease-in-out infinite;
  }
  &.done {
    opacity: 0.7;
    border-color: rgba(16,185,129,0.3);
    background: rgba(16,185,129,0.03);
    animation: step-done-pop 0.5s cubic-bezier(0.68, -0.55, 0.265, 1.55);
  }
}
@keyframes step-pulse {
  0%, 100% { box-shadow: 0 0 24px rgba(251,114,153,0.12); }
  50% { box-shadow: 0 0 36px rgba(251,114,153,0.22); }
}
@keyframes step-done-pop {
  0% { transform: scale(1); }
  50% { transform: scale(1.02); }
  100% { transform: scale(1); }
}
.step-icon-wrapper {
  width: 34px; height: 34px; display: flex; align-items: center; justify-content: center;
  border-radius: 10px; font-size: 16px; flex-shrink: 0;
  transition: all 0.4s ease;
  background: #F3F4F6; color: var(--text-muted);
  position: relative; z-index: 1;
  .active & { background: rgba(251,114,153,0.1); color: var(--bili-pink); box-shadow: 0 0 16px rgba(251,114,153,0.2); }
  .done & { background: rgba(16,185,129,0.1); color: var(--sentiment-positive); }
}
.step-spin {
  animation: spin-slow 1.5s linear infinite;
}
.step-label {
  font-size: 14px; color: var(--text-primary); font-weight: 500;
  flex: 1; text-align: left;
}
.step-bar {
  width: 80px; height: 3px; background: #E5E7EB; border-radius: 2px;
  overflow: hidden; flex-shrink: 0;
}
.step-bar-fill {
  display: block; height: 100%; width: 100%;
  background: linear-gradient(90deg, var(--bili-pink), var(--bili-blue));
  border-radius: 2px;
  animation: bar-progress 0.9s ease;
}
@keyframes bar-progress {
  from { width: 0%; }
  to { width: 100%; }
}
.step-check {
  font-size: 10px; font-weight: 700; color: var(--sentiment-positive);
  letter-spacing: 1px; flex-shrink: 0;
}

.enter-btn {
  display: inline-flex; align-items: center; gap: 8px;
  padding: 14px 40px;
  border: 2px solid var(--bili-pink);
  border-radius: 16px;
  background: transparent;
  color: var(--bili-pink);
  font-size: 16px; font-weight: 700; letter-spacing: 3px;
  cursor: pointer;
  transition: all 0.35s cubic-bezier(0.22, 0.61, 0.36, 1);
  &:hover {
    background: linear-gradient(135deg, var(--bili-pink), #E8618A);
    color: #fff; border-color: transparent;
    box-shadow: 0 8px 30px rgba(251,114,153,0.35);
    transform: translateY(-3px);
  }
  &:active { transform: scale(0.97); }
}

.fade-up-enter-active { animation: fade-in-up 0.5s cubic-bezier(0.22,0.61,0.36,1); }
.fade-up-leave-active { animation: fade-in 0.2s ease reverse; }
</style>