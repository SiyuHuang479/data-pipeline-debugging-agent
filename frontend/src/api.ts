// Vite proxies /api in development. The built application is same-origin.
export async function api<T>(path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  const response = await fetch('/api' + path, {signal, ...(body === undefined ? {} : {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)
  })})
  if (!response.ok) {
    const data = await response.json().catch(() => ({}))
    throw new Error(typeof data.detail === 'string' ? data.detail : `Request failed (HTTP ${response.status})`)
  }
  return response.json() as Promise<T>
}
export const errorText = (e: unknown) => e instanceof Error ? e.message : String(e)
