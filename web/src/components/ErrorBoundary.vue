<template>
  <div v-if="!error">
    <slot />
  </div>
  <div v-else class="mx-auto my-4 w-fit rounded-lg bg-red-50 border border-red-200 text-red-600 px-4 py-2">
    <div>渲染出错：{{ message }}</div>
    <button
      class="mt-2 rounded border border-red-300 px-2 py-0.5 text-sm hover:bg-red-100"
      @click="reset"
    >
      重试
    </button>
  </div>
</template>

<script setup lang="ts">
// ErrorBoundary：捕获子树渲染错误，展示可重试降级（设计 §8.x 前端健壮性）。
import { onErrorCaptured, ref } from 'vue'

const error = ref<unknown>(null)

onErrorCaptured((err) => {
  error.value = err
  return false
})

const message = computed(() => {
  const e = error.value as { message?: string } | null
  return e?.message ?? String(error.value ?? 'unknown')
})

function reset() {
  error.value = null
}
</script>
