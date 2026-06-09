import { defineStore } from 'pinia'
import { ref } from 'vue'
import { io } from 'socket.io-client'
import { useAuthStore } from './auth'

export const useWebsocketStore = defineStore('websocket', () => {
  const socket = ref(null)
  const connected = ref(false)
  const newAlarms = ref([])

  function connect() {
    const authStore = useAuthStore()
    if (!authStore.accessToken) return

    socket.value = io('http://localhost:5000', {
      transports: ['websocket', 'polling'],
      auth: { token: authStore.accessToken },
      reconnection: true,
      reconnectionDelay: 1000,
      reconnectionDelayMax: 30000,
      reconnectionAttempts: Infinity
    })

    socket.value.on('connect', () => {
      connected.value = true
      socket.value.emit('subscribe', { channel: 'alarm_global' })
    })

    socket.value.on('disconnect', () => {
      connected.value = false
    })

    socket.value.on('alarm', (alarm) => {
      newAlarms.value.unshift(alarm)
      if (newAlarms.value.length > 50) newAlarms.value.pop()
    })
  }

  function disconnect() {
    if (socket.value) {
      socket.value.disconnect()
      socket.value = null
      connected.value = false
    }
  }

  return { socket, connected, newAlarms, connect, disconnect }
})
