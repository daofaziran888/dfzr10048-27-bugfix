/** 配额领用与结算接口：配额页和转写任务页共用同一套结算结果。 */
import { request } from './client'

const jsonHeaders = { 'Content-Type': 'application/json' }

export type QuotaClaim = {
  claim_id: string
  channel: string
  engine: string
  task_id: string
  minutes: number
  required_minutes: number
  status: string
  reason: string
  balance_after: number
  available_minutes: number
  settled: boolean
  outcome: string
  position?: number
  waiting_reason?: string
  next_available_minutes?: number
}

export type QuotaBalance = {
  quota_id: string
  channel: string
  engine: string
  daily_limit: number
  used_minutes: number
  available_minutes: number
  queued_count: number
  frozen: boolean
  next_available_minutes: number
  status: string
}

export type QuotaActionResult = {
  ok: boolean
  message: string
  entry?: Record<string, unknown> | null
}

export type TaskClaimInfo = {
  task_id: string
  status: string | null
  claim: QuotaClaim | null
  required_minutes: number
  available_minutes: number
  used_minutes: number
  daily_limit: number
  next_available_minutes: number
  reason: string
}

export type ClaimInput = {
  task_id: string
  minutes: number
  channel?: string
  engine?: string
  quota_id?: string
}

export type ReleaseInput = {
  receipt_id: string
  task_id: string
  minutes: number
  channel?: string
  engine?: string
  quota_id?: string
}

async function post<T>(path: string, body: unknown): Promise<T> {
  const response = await request(path, {
    method: 'POST',
    headers: jsonHeaders,
    body: JSON.stringify(body),
  })
  return (await response.json()) as T
}

async function get<T>(path: string): Promise<T> {
  const response = await request(path)
  if (!response.ok) throw new Error('配额数据读取失败')
  return (await response.json()) as T
}

export async function loadBalances(
  channel?: string,
  engine?: string,
): Promise<QuotaBalance[]> {
  const query = new URLSearchParams({
    ...(channel ? { channel } : {}),
    ...(engine ? { engine } : {}),
  }).toString()
  const payload = await get<{ items: QuotaBalance[] }>(`/api/quota/balances?${query}`)
  return payload.items
}

export async function loadQueue(
  channel?: string,
  engine?: string,
): Promise<QuotaClaim[]> {
  const query = new URLSearchParams({
    ...(channel ? { channel } : {}),
    ...(engine ? { engine } : {}),
  }).toString()
  const payload = await get<{ items: QuotaClaim[] }>(`/api/quota/queue?${query}`)
  return payload.items
}

export function claimQuota(input: ClaimInput): Promise<QuotaActionResult> {
  return post<QuotaActionResult>('/api/quota/claims', input)
}

export function releaseQuota(input: ReleaseInput): Promise<QuotaActionResult> {
  return post<QuotaActionResult>('/api/quota/releases', input)
}

export function settleClaim(
  claimId: string,
  outcome: 'success' | 'abandon' | 'interrupt',
  reason = '',
): Promise<QuotaActionResult> {
  return post<QuotaActionResult>(`/api/quota/claims/${encodeURIComponent(claimId)}/settle`, {
    task_id: '',
    outcome,
    reason,
  })
}

export function loadTaskClaim(taskId: string): Promise<TaskClaimInfo> {
  return get<TaskClaimInfo>(`/api/quota/tasks/${encodeURIComponent(taskId)}`)
}

export function startTask(taskId: string): Promise<QuotaActionResult> {
  return post<QuotaActionResult>(
    `/api/quota/tasks/${encodeURIComponent(taskId)}/start`, {})
}

export function produceTask(
  taskId: string,
  lineCount: number,
  avgConfidence: number,
  elapsedSeconds: number,
  claimId?: string,
): Promise<QuotaActionResult> {
  return post<QuotaActionResult>(
    `/api/quota/tasks/${encodeURIComponent(taskId)}/produce`,
    {
      line_count: lineCount,
      avg_confidence: avgConfidence,
      elapsed_seconds: elapsedSeconds,
      ...(claimId ? { claim_id: claimId } : {}),
    },
  )
}

export function interruptTask(taskId: string, reason = ''): Promise<QuotaActionResult> {
  return post<QuotaActionResult>(
    `/api/quota/tasks/${encodeURIComponent(taskId)}/interrupt`, { task_id: taskId, reason })
}

export function abandonTask(taskId: string, reason = ''): Promise<QuotaActionResult> {
  return post<QuotaActionResult>(
    `/api/quota/tasks/${encodeURIComponent(taskId)}/abandon`, { task_id: taskId, reason })
}
