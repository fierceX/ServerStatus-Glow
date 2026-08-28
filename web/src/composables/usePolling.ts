// usePolling：定时轮询 + 手动刷新（设计 §8.4）。
import { onBeforeUnmount, ref } from 'vue'

export function usePolling<T>(fetcher: () => Promise<T>, intervalMs: number) {
  const data = ref<T>()
  const loading = ref(true)
  const error = ref(false)
  let timer: ReturnType<typeof setInterval> | undefined
  let inFlight = false

  async function load() {
    if (inFlight)
      return
    inFlight = true
    try {
      data.value = await fetcher()
      error.value = false
    }
    catch {
      error.value = true
    }
    finally {
      inFlight = false
      loading.value = false
    }
  }

  function start() {
    void load()
    timer = setInterval(load, intervalMs)
  }

  function stop() {
    if (timer) {
      clearInterval(timer)
      timer = undefined
    }
  }

  onBeforeUnmount(stop)

  return { data, loading, error, load, start, stop }
}
