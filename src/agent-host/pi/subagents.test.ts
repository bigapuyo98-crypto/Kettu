import { afterEach, describe, expect, it, vi } from 'vitest'
import type { MapperEffect } from '../session-updates'
import { PiSubagents, subagentToolTitle, subagentWidget } from './subagents'

function track(readAsyncStatus?: (dir: string) => Promise<Record<string, unknown> | null>) {
  const effects: Extract<MapperEffect, { kind: 'subagent' }>[] = []
  const tracker = new PiSubagents(
    () => 'parent',
    (effect) => effects.push(effect),
    readAsyncStatus,
  )
  const widget = (...runs: unknown[]) => {
    const data = { kind: 'pi-subagents.async-status-snapshot', generatedAt: 9000, runs }
    tracker.widget(
      subagentWidget('subagent-async', [`PI_SUBAGENT_ASYNC_JSON:${JSON.stringify(data)}`])!,
    )
  }
  return { tracker, effects, widget }
}

afterEach(() => vi.useRealTimers())

describe('PiSubagents', () => {
  it('does not settle a known background run when replaying an unresolved snapshot subset', () => {
    const { effects, tracker, widget } = track()
    const background = { id: 'background', kind: 'subagent', state: 'running' }
    widget(background)
    tracker.start('foreground', { agent: 'scout' })
    tracker.tool('foreground', { details: { progress: [{ status: 'running' }] } }, false)
    widget(background, { ...background, id: 'new' })
    tracker.tool('foreground', { details: { runId: 'new', results: [{ exitCode: 0 }] } }, true)
    expect(effects.filter((effect) => effect.sessionId.endsWith(':background'))).toMatchObject([
      { state: { kind: 'running' } },
    ])
  })

  it('keeps the root id and merges a single widget step before ID-less foreground progress', () => {
    const { effects, tracker, widget } = track()
    tracker.start('tool', { agent: 'scout', task: 'Read the repository' })
    widget({
      id: 'job',
      kind: 'subagent',
      state: 'running',
      activity: { turnCount: 2, currentTool: 'old' },
      children: [
        {
          id: 'step-0',
          kind: 'step',
          agent: 'reviewer',
          model: 'provider/model',
          thinking: 'high',
          progressText: 'Checking the diff',
          activity: { currentTool: 'read' },
        },
      ],
    })
    expect(effects[0]).toMatchObject({
      sessionId: 'pi-subagent:parent:job',
      role: 'reviewer',
      model: 'provider/model',
      thinking: 'high',
      activityLabel: 'read',
      turnCount: 2,
      preview: 'Checking the diff',
    })
    tracker.tool(
      'tool',
      { details: { progress: [{ status: 'running', inputTokens: 20, outputTokens: 1 }] } },
      false,
    )
    tracker.tool(
      'tool',
      { details: { runId: 'job', results: [{ finalOutput: 'Done', exitCode: 0 }] } },
      true,
    )
    expect(new Set(effects.map((effect) => effect.sessionId))).toEqual(
      new Set(['pi-subagent:parent:job']),
    )
    expect(effects.at(-1)).toMatchObject({
      state: { kind: 'idle', stopReason: 'end_turn' },
      usageSnapshot: { tokens: { total: 21 } },
      output: 'Done',
    })
  })

  it('retires published temporary usage when a notification already claimed the canonical id', () => {
    const { effects, tracker } = track()
    tracker.start('tool', { agent: 'scout' })
    tracker.tool('tool', { details: { progress: [{ inputTokens: 20, cost: 0.01 }] } }, false)
    tracker.notify({
      role: 'custom',
      customType: 'subagent-notify',
      details: { runId: 'job', status: 'completed', resultPreview: 'Finished' },
    } as Parameters<typeof tracker.notify>[0])
    tracker.tool('tool', { details: { runId: 'job', results: [{ exitCode: 0 }] } }, true)

    const current = new Map(effects.map((effect) => [effect.sessionId, effect]))
    expect(current.get('pi-subagent:parent:tool:0')).toMatchObject({
      state: { kind: 'idle', stopReason: 'cancelled' },
      usageSnapshot: { tokens: null, cost: null },
    })
    expect(current.get('pi-subagent:parent:job')).toMatchObject({
      state: { kind: 'idle', stopReason: 'end_turn' },
      output: 'Finished',
      usageSnapshot: { tokens: { total: 20 }, cost: { amount: 0.01 } },
    })
  })

  it('reads workflow child activity and unsplit live tokens', () => {
    const { effects, tracker } = track()
    tracker.start('tool', { workflow: 'parallel' })
    tracker.tool(
      'tool',
      {
        details: {
          mode: 'workflow',
          workflowChildren: {
            workflowRunId: 'flow',
            children: [
              {
                childId: 'task-1',
                state: 'running',
                activity: { currentTool: 'read', toolCount: 2, tokens: 83 },
              },
            ],
          },
        },
      },
      false,
    )
    expect(effects).toMatchObject([
      {
        sessionId: 'pi-subagent:parent:flow:task-1',
        activityLabel: 'read',
        toolCount: 2,
        usageSnapshot: { tokens: { total: 83, input: 83, output: 0 } },
      },
    ])
  })

  it.each([{ detached: true }, { status: 'detached' }, { progress: { status: 'detached' } }])(
    'keeps a detached receipt running until its terminal notice (%j)',
    (receipt) => {
      const { effects, tracker, widget } = track()
      tracker.start('tool', { agent: 'scout' })
      tracker.tool('tool', { details: { progress: [{ status: 'running' }] } }, false)
      tracker.tool(
        'tool',
        { details: { runId: 'job', results: [{ ...receipt, exitCode: -2 }] } },
        true,
        true,
      )
      expect(effects.every((effect) => effect.state?.kind === 'running')).toBe(true)
      widget({ id: 'job', kind: 'subagent', state: 'running' })
      tracker.notify({
        role: 'custom',
        customType: 'subagent-notify',
        content: 'Generic notification',
        details: { runId: 'job', status: 'completed', resultPreview: 'Finished after handoff' },
      } as Parameters<typeof tracker.notify>[0])
      expect(new Set(effects.map((effect) => effect.sessionId)).size).toBe(1)
      expect(effects.at(-1)).toMatchObject({
        state: { kind: 'idle', stopReason: 'end_turn' },
        preview: 'Finished after handoff',
        output: 'Finished after handoff',
      })
    },
  )

  it('binds an async workflow launch to children already present in its widget snapshot', async () => {
    vi.useFakeTimers()
    const read = vi.fn(async () => ({
      steps: [{ workflowKey: 'task-1', tokens: { input: 12, output: 3 } }],
    }))
    const { effects, tracker, widget } = track(read)
    const flow = { id: 'flow', kind: 'workflow', state: 'running' }
    const task = { id: 'task-1', state: 'running' }
    widget({ ...flow, children: [task] })
    tracker.start('tool', { workflow: 'parallel', async: true })
    tracker.tool(
      'tool',
      { details: { mode: 'workflow', asyncId: 'flow', asyncDir: 'flow-dir', results: [] } },
      true,
    )
    widget({ ...flow, state: 'completed', children: [{ ...task, state: 'completed' }] })
    await vi.runAllTimersAsync()

    expect(new Set(effects.map((effect) => effect.sessionId))).toEqual(
      new Set(['pi-subagent:parent:flow:task-1']),
    )
    expect(effects.at(-1)).toMatchObject({
      state: { kind: 'idle' },
      usageSnapshot: { tokens: { total: 15 } },
    })
    expect(read).toHaveBeenCalledExactlyOnceWith('flow-dir', 'flow')
  })

  it('reads each result preview from grouped completion content without its metadata', () => {
    const { effects, tracker } = track()
    tracker.notify({
      role: 'custom',
      customType: 'subagent-notify',
      content: [
        'Background tasks completed (2): **scout**, **reviewer**',
        '',
        '1. scout',
        'Workflow receipt: /tmp/receipt.json',
        'Found the entry points:',
        '',
        '1. src/index.ts',
        '',
        '2. src/main.ts',
        'Retention-managed async directory: /tmp/scout',
        'Session file: /tmp/scout.jsonl',
        '',
        '2. reviewer',
        'Verified the results.',
        'Watchdog blockers:',
        '- reviewer: Inspect the tests (addressed)',
        'Parallel handoff: /tmp/handoff.json',
        'Workflow run: flow',
        'Session share error: unavailable',
        '',
        'Parent action: Read the saved results above and resume the already-authorized parent task.',
      ].join('\n'),
      display: false,
      details: {
        runs: [
          { runId: 'scout-run', agent: 'scout', asyncDir: '/tmp/scout', status: 'completed' },
          { runId: 'review-run', agent: 'reviewer', status: 'completed' },
        ],
      },
    } as Parameters<typeof tracker.notify>[0])

    expect(effects).toMatchObject([
      {
        sessionId: 'pi-subagent:parent:scout-run',
        preview: 'Found the entry points:\n\n1. src/index.ts\n\n2. src/main.ts',
        output: 'Found the entry points:\n\n1. src/index.ts\n\n2. src/main.ts',
      },
      {
        sessionId: 'pi-subagent:parent:review-run',
        preview: 'Verified the results.',
        output: 'Verified the results.',
      },
    ])
  })

  it.each([
    { recentOutput: ['Earlier output', 'Status only output', ' '] },
    { progressText: 'Status only output' },
  ])('fills a missing preview from async status (%j)', async (step) => {
    vi.useFakeTimers()
    const { effects, tracker } = track(async () => ({ steps: [step] }))
    tracker.start('tool', { agent: 'scout', async: true })
    tracker.tool('tool', { details: { runId: 'job', asyncDir: 'job-dir', results: [] } }, true)
    await vi.runAllTimersAsync()
    expect(effects.at(-1)?.preview).toBe('Status only output')
  })

  it('throttles async status widget reads and refreshes immediately on completion', async () => {
    vi.useFakeTimers()
    const read = vi.fn(async () => ({
      steps: [{ tokens: { input: 30, output: 5 }, totalCost: { costUsd: 0.05 } }],
    }))
    const { effects, tracker, widget } = track(read)
    tracker.start('tool', { agent: 'scout' })
    tracker.tool('tool', { details: { asyncId: 'job', asyncDir: 'job-dir', results: [] } }, true)
    const node = { id: 'job', kind: 'subagent', state: 'running' }
    widget(node)
    await vi.advanceTimersByTimeAsync(999)
    widget(node)
    expect(read).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    widget(node)
    expect(read).toHaveBeenCalledTimes(2)
    tracker.notify({
      role: 'custom',
      customType: 'subagent-notify',
      details: { runId: 'job', status: 'completed' },
    } as Parameters<typeof tracker.notify>[0])
    expect(read).toHaveBeenCalledTimes(3)
    await vi.runAllTimersAsync()
    expect(effects.at(-1)).toMatchObject({
      state: { kind: 'idle' },
      usageSnapshot: { tokens: { total: 35 }, cost: { amount: 0.05 } },
    })
  })
  it.each(['nested', 'top-level'])(
    'uses %s parallel task inputs for each workflow child',
    (shape) => {
      const { effects, tracker } = track()
      const tasks = [
        { agent: 'scout', task: 'Read the repository' },
        { agent: 'reviewer', task: 'Review the changes' },
      ]
      const args = {
        workflow: 'parallel',
        ...(shape === 'nested' ? { args: { tasks } } : { tasks }),
      }
      tracker.start('parallel', args)
      tracker.tool(
        'parallel',
        {
          details: {
            mode: 'workflow',
            workflowChildren: {
              workflowRunId: 'workflow-run',
              children: [
                { childId: 'task-2', state: 'running', task: '[prompt redacted]' },
                { childId: 'task-1', state: 'running' },
              ],
            },
          },
        },
        false,
      )

      expect(subagentToolTitle(args)).toBe('subagent - parallel (2)')
      expect(effects).toMatchObject([
        { role: 'reviewer', prompt: 'Review the changes' },
        { role: 'scout', prompt: 'Read the repository' },
      ])
    },
  )
  it('ignores older activity snapshots even when they report a different state', () => {
    vi.useFakeTimers()
    const { effects, tracker, widget } = track()
    const run = { id: 'job', kind: 'subagent' }
    widget({ ...run, state: 'running', activity: { lastActivityAt: 2000 }, progressText: 'New' })
    widget({ ...run, state: 'paused', activity: { lastActivityAt: 1000 }, progressText: 'Old' })
    widget({ ...run, state: 'complete', activity: { lastActivityAt: 1500 } })
    vi.runAllTimers()
    expect(effects).toMatchObject([
      { state: { kind: 'running' }, lastActivityAt: 2000, preview: 'New' },
    ])

    tracker.notify({
      role: 'custom',
      customType: 'subagent-notify',
      details: {
        runs: [{ runId: 'job', status: 'completed', summary: 'Finished' }],
      },
    } as Parameters<typeof tracker.notify>[0])
    widget({ ...run, state: 'running', activity: { lastActivityAt: 3000 } })
    expect(effects).toHaveLength(2)
    expect(effects.at(-1)).toMatchObject({
      state: { kind: 'idle' },
      lastActivityAt: 2000,
      output: 'Finished',
    })
  })

  it('keeps cumulative usage monotonic through throttled progress and final results', () => {
    vi.useFakeTimers()
    const { effects, tracker } = track()
    tracker.start('tool', { agent: 'scout', task: 'Read the repository' })
    const progress = (inputTokens: number, cost: number, lastActivityAt: number) => {
      tracker.tool(
        'tool',
        {
          details: {
            progress: [
              { index: 0, status: 'running', inputTokens, outputTokens: 2, cost, lastActivityAt },
            ],
          },
        },
        false,
      )
    }
    progress(10, 0.01, 1000)
    progress(20, 0.02, 2000)
    progress(30, 0.03, 3000)
    progress(99, 0.99, 1500)
    expect(effects).toHaveLength(1)
    vi.runAllTimers()
    expect(effects).toHaveLength(2)
    expect(effects.at(-1)).toMatchObject({
      lastActivityAt: 3000,
      usageSnapshot: { tokens: { total: 32 }, cost: { amount: 0.03, currency: 'USD' } },
    })
    tracker.tool(
      'tool',
      {
        details: {
          runId: 'run',
          results: [
            { exitCode: 0, finalOutput: 'Done', usage: { input: 5, output: 1, cost: 0.01 } },
          ],
        },
      },
      true,
    )
    expect(effects.at(-1)).toMatchObject({
      lastActivityAt: 3000,
      state: { kind: 'idle', stopReason: 'end_turn', tokens: null },
      usageSnapshot: { tokens: { total: 32 }, cost: { amount: 0.03, currency: 'USD' } },
      output: 'Done',
    })
  })

  it('clears the scheduled update and settles a running child when stopped', () => {
    vi.useFakeTimers()
    const { effects, tracker, widget } = track()
    const run = { id: 'job', kind: 'subagent', state: 'running' }
    widget({ ...run, activity: { lastActivityAt: 1000 } })
    widget({ ...run, activity: { lastActivityAt: 2000 } })
    expect(effects).toHaveLength(1)
    tracker.stop()
    vi.runAllTimers()
    expect(effects).toHaveLength(2)
    expect(effects.at(-1)).toMatchObject({
      lastActivityAt: 2000,
      state: { kind: 'idle', stopReason: 'cancelled', tokens: null },
    })
  })
})
