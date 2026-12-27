export class APIError extends Error {
  readonly status: number
  readonly requestID?: string
  readonly errorCode?: string
  readonly recordingID?: string
  constructor(status: number, message: string, requestID?: string, errorCode?: string, recordingID?: string) {
    super(message); this.name = 'APIError'; this.status = status; this.requestID = requestID; this.errorCode = errorCode
    this.recordingID = recordingID
  }
}

// A retry cannot install a missing service or grant a permission. Keep the
// one automatic retry for network failures, timeouts and transient 5xx errors.
export function retryQuery(failureCount: number, error: Error) {
  if (failureCount >= 1) return false
  if (!(error instanceof APIError)) return true
  return error.status === 0 || error.status === 408 || (error.status >= 500 && error.status !== 501)
}

let csrfToken = ''
let unauthorizedEventSent = false
export function setCSRFToken(token: string | undefined) { csrfToken = token ?? ''; if (token) unauthorizedEventSent = false }
export function invalidateCSRFToken() { csrfToken = '' }

type RequestOptions = Omit<RequestInit, 'body'> & { body?: unknown }
export async function api<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const requestToken = csrfToken
  const method = (options.method ?? 'GET').toUpperCase()
  const headers = new Headers(options.headers)
  if (options.body !== undefined) headers.set('Content-Type', 'application/json')
  if (!['GET', 'HEAD', 'OPTIONS'].includes(method) && csrfToken) headers.set('X-CSRF-Token', csrfToken)
  let response: Response
  try {
    response = await fetch(path, {
      ...options, method, headers, credentials: 'same-origin',
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    })
  } catch {
    throw new APIError(0, '서버에 연결할 수 없습니다. 네트워크 상태를 확인하세요.')
  }
  const contentType = response.headers.get('content-type') ?? ''
  const data: unknown = contentType.includes('json') ? await response.json().catch(() => null) : await response.text().catch(() => '')
  if (!response.ok) {
    const isCredentialSubmission = path === '/api/auth/login' || path === '/api/auth/bootstrap'
    if (response.status === 401 && requestToken === csrfToken && path !== '/api/auth/session' && !isCredentialSubmission && !unauthorizedEventSent) {
      unauthorizedEventSent = true
      invalidateCSRFToken()
      window.dispatchEvent(new CustomEvent('ir:unauthorized'))
    }
    const payloadError = typeof data === 'object' && data !== null && 'error' in data ? (data as { error: unknown }).error : undefined
    const payloadCode = typeof data === 'object' && data !== null
      ? ('error_code' in data ? (data as { error_code: unknown }).error_code : 'code' in data ? (data as { code: unknown }).code : undefined)
      : undefined
    const payloadMessage = typeof data === 'object' && data !== null && 'message' in data ? (data as { message: unknown }).message : undefined
    const detail = typeof payloadMessage === 'string' && payloadMessage.trim() ? payloadMessage : typeof payloadError === 'string' && payloadError.trim() ? payloadError : `요청 실패 (${response.status})`
    const conflict = response.status === 409 && payloadCode === 'source_already_recording' &&
      data && typeof data === 'object' && 'recording_id' in data ? data.recording_id : undefined
    throw new APIError(response.status, detail, response.headers.get('X-Request-ID') ?? undefined, typeof payloadCode === 'string' ? payloadCode : undefined,
      typeof conflict === 'string' && /^[0-9a-f]{32}$/.test(conflict) ? conflict : undefined)
  }
  if (requestToken === csrfToken && typeof data === 'object' && data !== null && 'csrf_token' in data) {
    const token = (data as { csrf_token?: unknown }).csrf_token
    if (typeof token === 'string') setCSRFToken(token)
  }
  return data as T
}

export function queryString(values: Record<string, string | number | boolean | undefined | null>): string {
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(values)) if (value !== undefined && value !== null && value !== '') params.set(key, String(value))
  const result = params.toString()
  return result ? `?${result}` : ''
}
