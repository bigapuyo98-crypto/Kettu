import type { SessionSummary } from '@shared/agent-host'
import { subagentRunning } from '@shared/session-groups'
import type { SessionUsage, SubagentInfo, ToolEntry } from '@shared/thread'
import type { SubagentStep } from '@renderer/features/session/subagent/progress'

type Child = Pick<SessionSummary, 'id' | 'origin' | 'parentId' | 'createdAt'>
type ChildStatus = Pick<SessionSummary, 'status' | 'attention' | 'permissionCount' | 'lastTurn'>

export function subagentsOf<T extends Child>(children: readonly T[], parentId: string): T[] {
  return children
    .filter((child) => child.origin === 'subagent' && child.parentId === parentId)
    .sort((a, b) => a.createdAt - b.createdAt)
}

export function subagentStatus(
  child: ChildStatus,
  stopReason: string | null = child.lastTurn?.reason ?? null,
) {
  if (
    child.permissionCount > 0 ||
    child.attention === 'permission' ||
    child.status === 'awaiting_permission'
  ) {
    return 'waiting'
  }
  if (child.status === 'failed' || child.attention === 'error') return 'failed'
  if (subagentRunning(child)) return 'running'
  return stopReason === 'cancelled' ? 'cancelled' : 'completed'
}

export function subagentCounts(
  children: readonly (Child & ChildStatus)[],
  parentId: string | null,
) {
  const counts = {
    total: 0,
    running: 0,
    waiting: 0,
    completed: 0,
    failed: 0,
    cancelled: 0,
  }
  for (const child of children) {
    if (child.origin !== 'subagent' || child.parentId !== parentId) continue
    counts.total++
    counts[subagentStatus(child)]++
  }
  return counts
}

export function subagentUsageRevision(
  children: readonly (ChildStatus & Pick<SessionSummary, 'updatedAt'>)[],
): string {
  return children
    .map((child) => {
      const status = subagentStatus(child)
      return status === 'running' || status === 'waiting' ? '' : child.updatedAt
    })
    .join(':')
}

export function subagentUsage(
  stored: SessionUsage | null | undefined,
  live: SessionUsage | null,
): SessionUsage | null {
  if (!stored || !live) return live ?? stored ?? null
  if (!live.tokens && !live.cost) return live
  const tokens =
    live.tokens && live.tokens.total >= (stored.tokens?.total ?? 0) ? live.tokens : stored.tokens
  const cost =
    !live.cost ||
    (stored.cost?.currency === live.cost.currency && stored.cost.amount > live.cost.amount)
      ? stored.cost
      : live.cost
  return tokens === live.tokens && cost === live.cost ? live : { ...live, tokens, cost }
}

export function subagentUsageTotals(usages: Iterable<SessionUsage | null | undefined>) {
  let tokens: number | null = null
  const costByCurrency = new Map<string, number>()
  for (const usage of usages) {
    if (usage?.tokens) tokens = (tokens ?? 0) + usage.tokens.total
    if (usage?.cost) {
      const { amount, currency } = usage.cost
      costByCurrency.set(currency, (costByCurrency.get(currency) ?? 0) + amount)
    }
  }
  return { tokens, costs: [...costByCurrency].map(([currency, amount]) => ({ currency, amount })) }
}

export type PaneStep = Pick<SubagentStep, 'id' | 'title'> & {
  status: ToolEntry['status'] | 'waiting'
  detail?: string | null
}

const RECENT_STEPS = 10

export function recentSubagentSteps(
  live: SubagentInfo['recentSteps'],
  tools: readonly SubagentStep[] | undefined,
): PaneStep[] {
  if (live?.length) return live.slice(-RECENT_STEPS)
  return (tools ?? []).slice(-RECENT_STEPS).map((tool) => ({
    id: tool.id,
    title: tool.title,
    status: tool.waiting ? 'waiting' : tool.status,
    detail: tool.locations[0]?.path ?? tool.rawInput,
  }))
}
