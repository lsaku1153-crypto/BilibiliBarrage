import { defineStore } from "pinia"
import { ref } from "vue"
import api from "@/utils/axios"

export const useOpinionStore = defineStore("opinion", () => {
  const sentiment = ref(null)
  const dpm = ref([])
  const hotwords = ref([])
  const alarms = ref([])
  const loading = ref(false)

  // Helper: extract items array from paginated response
  function _items(resp) {
    return resp?.data?.data?.items || resp?.data?.data || []
  }

  // ===== Realtime =====
  async function fetchSentiment(params = {}) {
    const { data } = await api.get("/opinion/realtime/sentiment", { params })
    const items = data.data?.items || []
    // Aggregate: sum all items for pie chart
    const agg = { positive_count: 0, neutral_count: 0, negative_count: 0, total_danmaku: 0 }
    items.forEach(i => {
      agg.positive_count += i.positive_count || 0
      agg.neutral_count += i.neutral_count || 0
      agg.negative_count += i.negative_count || 0
      agg.total_danmaku += i.total_danmaku || 0
    })
    const t = agg.positive_count + agg.neutral_count + agg.negative_count || 1
    agg.positive_ratio = +(agg.positive_count / t).toFixed(4)
    agg.neutral_ratio = +(agg.neutral_count / t).toFixed(4)
    agg.negative_ratio = +(agg.negative_count / t).toFixed(4)
    sentiment.value = agg
    return agg
  }

  async function fetchDPM(params = {}) {
    const { data } = await api.get("/opinion/realtime/dpm", { params })
    dpm.value = data.data?.items || []
    return dpm.value
  }

  async function fetchHotwords(params = {}) {
    const { data } = await api.get("/opinion/realtime/hotwords", { params })
    hotwords.value = data.data?.words || data.data || []
    return hotwords.value
  }

  // Raw sentiment items for heatmap (unaggregated)
  async function fetchSentimentRaw(params = {}) {
    const { data } = await api.get("/opinion/realtime/sentiment", { params })
    return data.data?.items || []
  }

  async function fetchAlarms(params = {}) {
    const { data } = await api.get("/opinion/realtime/alarms", { params })
    alarms.value = data.data?.items || data.data || []
    return alarms.value
  }

  async function fetchHotVideos(params = {}) {
    const { data } = await api.get("/opinion/realtime/hot-videos", { params })
    return data.data?.videos || data.data || []
  }

  async function fetchUpIndex(params = {}) {
    const { data } = await api.get("/opinion/realtime/up-index", { params })
    return data.data?.items || data.data || []
  }

  async function fetchWaterArmy(params = {}) {
    const { data } = await api.get("/opinion/realtime/water-army", { params })
    return data.data?.items || data.data || []
  }

  // ===== Offline =====
  async function fetchTrend(params = {}) {
    const { data } = await api.get("/opinion/offline/trend", { params })
    return data.data?.items || data.data || []
  }

  async function fetchUpHealth(params = {}) {
    const { data } = await api.get("/opinion/offline/up-health", { params })
    return data.data?.items || data.data || []
  }

  async function fetchWordcloud(params = {}) {
    const { data } = await api.get("/opinion/offline/wordcloud", { params })
    return data.data?.words || data.data?.items || data.data || []
  }

  async function fetchPartitionRanking(params = {}) {
    const { data } = await api.get("/opinion/offline/partition-ranking", { params })
    return data.data?.items || data.data || []
  }

  async function fetchEngagementLink(params = {}) {
    const { data } = await api.get("/opinion/offline/engagement-link", { params })
    return data.data?.items || data.data || []
  }

  async function fetchChurnRisk(params = {}) {
    const { data } = await api.get("/opinion/offline/churn-risk", { params })
    return data.data?.items || data.data || []
  }

  async function fetchUserProfile(params = {}) {
    const { data } = await api.get("/opinion/offline/user-profile", { params })
    return data.data?.items || data.data || []
  }

  // ===== Recommend =====
  async function fetchRecommendVideos(params = {}) {
    const { data } = await api.get("/opinion/recommend/videos", { params })
    return data.data?.recommendations || data.data?.items || data.data || []
  }

  async function fetchSimilarOpinion(videoId) {
    const { data } = await api.get("/opinion/recommend/similar-opinion", { params: { seed_video_id: videoId } })
    return data.data?.items || data.data || []
  }

  return {
    sentiment, dpm, hotwords, alarms, loading,
    fetchSentimentRaw,
    fetchSentiment, fetchDPM, fetchHotwords, fetchAlarms,
    fetchHotVideos, fetchUpIndex, fetchWaterArmy,
    fetchTrend, fetchUpHealth, fetchWordcloud, fetchPartitionRanking,
    fetchEngagementLink, fetchChurnRisk, fetchUserProfile,
    fetchRecommendVideos, fetchSimilarOpinion
  }
})
