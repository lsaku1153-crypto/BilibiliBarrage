import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import api from '@/utils/axios'

export const useAuthStore = defineStore('auth', () => {
  const user = ref(null)
  const accessToken = ref(localStorage.getItem('access_token') || '')
  const refreshToken = ref(localStorage.getItem('refresh_token') || '')

  const isLoggedIn = computed(() => !!accessToken.value)
  const userRole = computed(() => user.value?.role || '')
  const userUpId = computed(() => user.value?.up_id || null)
  const userPermissions = computed(() => user.value?.permissions || [])

  function hasPermission(perm) {
    if (userRole.value === 'ADMIN') return true
    return userPermissions.value.includes(perm)
  }

  async function login(username, password) {
    const { data } = await api.post('/auth/login', { username, password })
    accessToken.value = data.data.access_token
    refreshToken.value = data.data.refresh_token
    user.value = data.data.user
    localStorage.setItem('access_token', accessToken.value)
    localStorage.setItem('refresh_token', refreshToken.value)
    return data.data
  }

  async function fetchMe() {
    try {
      const { data } = await api.get('/auth/me')
      user.value = data.data
    } catch {
      logout()
    }
  }

  async function refreshAccessToken() {
    try {
      const { data } = await api.post('/auth/refresh', {
        refresh_token: refreshToken.value
      })
      accessToken.value = data.data.access_token
      localStorage.setItem('access_token', accessToken.value)
    } catch {
      logout()
    }
  }

  function logout() {
    user.value = null
    accessToken.value = ''
    refreshToken.value = ''
    localStorage.removeItem('access_token')
    localStorage.removeItem('refresh_token')
  }

  return {
    user, accessToken, refreshToken,
    isLoggedIn, userRole, userUpId, userPermissions,
    login, fetchMe, refreshAccessToken, logout, hasPermission
  }
})
