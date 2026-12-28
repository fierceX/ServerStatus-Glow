// fetch 封装：超时 + AbortController（设计 §8.3：统一超时/重试到 http.ts）。

export class ApiError extends Error {
  status: number

  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

export async function http<T>(url: string, init: RequestInit = {}, timeoutMs = 10_000): Promise<T> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), timeoutMs)
  try {
    const resp = await fetch(url, { ...init, signal: controller.signal })
    if (!resp.ok) {
      const text = await resp.text().catch(() => '')
      throw new ApiError(resp.status, text || `HTTP ${resp.status}`)
    }
    // 204/205 或空响应体（如 DELETE/无返回 PATCH）不尝试 JSON 解析
    if (resp.status === 204 || resp.status === 205)
      return undefined as T
    const text = await resp.text()
    if (!text)
      return undefined as T
    return JSON.parse(text) as T
  }
  finally {
    clearTimeout(timer)
  }
}

/** JSON 请求体辅助（POST/带 Content-Type）。 */
export function jsonInit(body: unknown, method = 'POST'): RequestInit {
  return {
    method,
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  }
}
