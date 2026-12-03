import { describe, expect, it } from 'vitest'
import type { SessionSummary } from '@shared/agent-host'
import type { SessionUsage } from '@shared/thread'
import type { SubagentStep } from '@renderer/features/session/subagent/progress'
import {
  recentSubagentSteps,
  subagentCounts,
  subagentsOf,
  subagentUsage,
  subagentUsageRevision,
  subagentUsageTotals,
} from './subagents-model'

function child(id: string, createdAt: number, fields: Partial<SessionSummary> = {}) {
  return {
    id,
    createdAt,
    updatedAt: createdAt,
    parentId: 'parent',
    origin: 'subagent',
    status: 'ready',
    attention: 'none',
    permissionCount: 0,
    ...fields,
  } as const
}

function usage(total: number | null, cost: SessionUsage['cost']): SessionUsage {
  return {
    used: 999,
    size: 1000,
    tokens:
      total === null
        ? null
        : { total, input: total, output: 0, thought: null, cacheRead: null, cacheWrite: null },
    cost,
  }
}

describe('subagents monitor model', () => {
  it('shows only direct sub-agents, in stable launch order even when their state changes', () => {
    const children = [
      child('last', 2, { status: 'running' }),
      child('first', 1),
      child('tied', 1, { status: 'failed' }),
      child('manual', 0, { origin: 'user' }),
      child('nested', 0, { parentId: 'first' }),
    ]
    expect(subagentsOf(children, 'parent').map((child) => child.id)).toEqual([
      'first',
      'tied',
      'last',
    ])
  })

  it('counts waiting children separately even when a harness still says running', () => {
    expect(
      subagentCounts(
        [
          child('busy', 1, { status: 'running' }),
          child('needs-answer', 2, { status: 'running', permissionCount: 2 }),
          child('complete', 3),
          child('problem', 4, { attention: 'error' }),
          child('manual', 5, { origin: 'user' }),
          child('nested', 6, { parentId: 'busy' }),
        ],
        'parent',
      ),
    ).toEqual({ total: 4, running: 1, waiting: 1, completed: 1, failed: 1, cancelled: 0 })
  })

  it('sums only reported telemetry, without combining different currencies or context tokens', () => {
    expect(subagentUsageTotals([null, usage(null, null)])).toEqual({ tokens: null, costs: [] })
    expect(
      subagentUsageTotals([
        usage(0, { amount: 0, currency: 'USD' }),
        usage(40, { amount: 0.25, currency: 'USD' }),
        usage(null, { amount: 5, currency: 'CNY' }),
        usage(60, null),
      ]),
    ).toEqual({
      tokens: 100,
      costs: [
        { amount: 0.25, currency: 'USD' },
        { amount: 5, currency: 'CNY' },
      ],
    })
    expect(subagentUsageTotals([usage(0, null)]).tokens).toBe(0)
  })

  it('includes cold usage beyond the digest cache without replacing it with stale usage', () => {
    const usd = (amount: number) => ({ amount, currency: 'USD' })
    const stored = usage(20, usd(2))
    const usages = Array.from({ length: 125 }, (_, index) =>
      subagentUsage(
        stored,
        index === 0 ? usage(10, usd(1)) : index === 124 ? usage(30, usd(3)) : null,
      ),
    )
    expect(subagentUsageTotals(usages)).toEqual({ tokens: 2_510, costs: [usd(251)] })
    expect(subagentUsage(stored, usage(30, null))).toMatchObject({
      tokens: { total: 30 },
      cost: usd(2),
    })
    expect(subagentUsage(stored, usage(null, null))).toMatchObject({ tokens: null, cost: null })
  })

  it('refreshes stored usage for any settled child even while a newer sibling is active', () => {
    const cold = child('cold', 1, { updatedAt: 10 })
    const newer = child('newer', 2, { updatedAt: 30 })
    const active = child('active', 3, { status: 'running', updatedAt: 40 })
    const revision = subagentUsageRevision([cold, newer, active])
    expect(subagentUsageRevision([{ ...cold, updatedAt: 20 }, newer, active])).not.toBe(revision)
    expect(subagentUsageRevision([cold, newer, { ...active, updatedAt: 50 }])).toBe(revision)
  })

  it('uses the latest ten steps and preserves approval state and detail in thread fallbacks', () => {
    const tools: SubagentStep[] = Array.from({ length: 11 }, (_, i) => ({
      id: `step-${i}`,
      title: `Step ${i}`,
      toolKind: 'read',
      status: 'in_progress',
      locations: [{ path: '/work/report.txt' }],
      waiting: i === 10,
    }))
    const steps = recentSubagentSteps(undefined, tools)
    expect(steps).toHaveLength(10)
    expect(steps[0]?.id).toBe('step-1')
    expect(steps.at(-1)).toMatchObject({ status: 'waiting', detail: '/work/report.txt' })
    const live = [{ id: 'live', title: 'Live tool', status: 'completed' }] as const
    expect(recentSubagentSteps([...live], tools)).toEqual(live)
  })
})
