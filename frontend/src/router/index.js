import { createRouter, createWebHistory } from 'vue-router'
import { useAuthStore } from '@/store/auth'

const routes = [
  {
    path: '/login',
    name: 'Login',
    component: () => import('@/views/auth/Login.vue'),
    meta: { public: true }
  },
  {
    path: '/boot', name: 'Boot', component: () => import('@/views/BootSequence.vue'), meta: { title: '系统初始化' } }, { path: '/dashboard',
    name: 'Dashboard',
    component: () => import('@/views/Dashboard.vue'),
    meta: { title: '舆情监控大屏', perm: 'sentiment:view_all' }
  },
  {
    path: '/', redirect: '/dashboard',
    component: () => import('@/views/admin/AdminLayout.vue'),
    children: [
      {
        path: 'opinion/realtime',
        name: 'RealtimeSentiment',
        component: () => import('@/views/opinion/RealtimeSentiment.vue'),
        meta: { title: '实时情感分析', perm: 'sentiment:view_own' }
      },
      {
        path: 'opinion/video/:id',
        name: 'VideoDetail',
        component: () => import('@/views/opinion/VideoDetail.vue'),
        meta: { title: '视频舆情详情', perm: 'video:view_own' }
      },
      {
        path: 'opinion/report',
        name: 'OfflineReport',
        component: () => import('@/views/opinion/OfflineReport.vue'),
        meta: { title: '离线报表中心', perm: 'report:view_own' }
      },
      {
        path: 'opinion/recommend',
        name: 'RecommendList',
        component: () => import('@/views/opinion/RecommendList.vue'),
        meta: { title: '推荐视频', perm: 'recommend:view_own' }
      },
      {
        path: 'admin/users',
        name: 'UserManagement',
        component: () => import('@/views/admin/UserManagement.vue'),
        meta: { title: '用户管理', perm: 'user:manage' }
      },
      {
        path: 'admin/audit',
        name: 'AuditLog',
        component: () => import('@/views/admin/AuditLog.vue'),
        meta: { title: '审计日志', perm: 'audit:read' }
      }
    ]
  },
  {
    path: '/:pathMatch(.*)*',
    redirect: '/dashboard'
  }
]

const router = createRouter({
  history: createWebHistory(),
  routes
})

router.beforeEach(async (to, from, next) => {
  const authStore = useAuthStore()
  if (to.meta.public) return next()
  if (!authStore.isLoggedIn) return next('/login')
  // 刷新后恢复用户信息
  if (!authStore.user) {
    try { await authStore.fetchMe() } catch { authStore.logout(); return next('/login') }
  }
  if (to.meta.perm && !authStore.hasPermission(to.meta.perm)) {
    return next('/dashboard')
  }
  next()
})

export default router
