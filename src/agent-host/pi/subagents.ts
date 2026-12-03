import { cutToolOutput, type SubagentLiveStep } from '@shared/thread'
import { mergeSubagentUsage, type MapperEffect, type SubagentState } from '../session-updates'
import type { PiMessage, PiToolResult } from './protocol'

const SNAPSHOT_PREFIX = 'PI_SUBAGENT_ASYNC_JSON:'
const UPDATE_MS = 250
const STATUS_UPDATE_MS = 1_000
const PREVIEW_LENGTH = 400
const NOTIFY_METADATA =
  /^(?:Workflow receipt: |Retention-managed async directory: |Workflow run: |Child runs: |Parallel handoff: |Reconciled detached child: |High-importance watchdog concerns:|Watchdog blockers:|Session: |Session file: |Session share error: |Run ID: )/m

type Fields = Record<string, unknown>
type SubagentEffect = Extract<MapperEffect, { kind: 'subagent' }>
type Telemetry = Omit<SubagentEffect, 'kind' | 'sessionId'>

function fields(value: unknown): Fields {
  return value && typeof value === 'object' && !Array.isArray(value) ? (value as Fields) : {}
}

function rows(value: unknown): Fields[] {
  return Array.isArray(value) ? value.map(fields).filter((row) => Object.keys(row).length > 0) : []
}

function text(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() ? value.trim() : undefined
}

function number(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : undefined
}

function blockText(content: PiMessage['content']): string | undefined {
  return text(
    typeof content === 'string'
      ? content
      : rows(content)
          .map((block) => (block.type === 'text' ? (text(block.text) ?? '') : ''))
          .join(''),
  )
}

function parseNotifyPreviews(content: string | undefined, count: number): (string | undefined)[] {
  if (!content || !count) return []
  const body = content.replace(/\n\nParent action: [^\n]*$/, '')
  const readPreview = (block: string) => text(block.split(NOTIFY_METADATA, 1)[0])
  const single =
    /^(?:Background task|Detached foreground task) (?:completed|failed|paused|stopped): \*\*.+?\*\*[^\n]*\n/.exec(
      body,
    )
  if (count === 1 && single) {
    const block = body
      .slice(single[0].length)
      .replace(/^Workflow receipt: [^\n]*\n/, '')
      .replace(/^\n?Scheduled run from [^\n]*\n/, '')
    return [readPreview(block)]
  }

  const grouped = /^Background tasks completed \((\d+)\):([^\n]*)/.exec(body)
  if (!grouped || Number(grouped[1]) !== count) return []
  const agents = Array.from(grouped[2]!.matchAll(/\*\*(.+?)\*\*/g), ([, agent]) => agent)
  const sections: RegExpExecArray[] = []
  for (const section of body.matchAll(/\n\n(\d+)\. ([^\n]+)/g)) {
    const [, ordinal, heading] = section
    const agent = agents[sections.length]
    // The preview can itself contain numbered lists.
    if (
      Number(ordinal) === sections.length + 1 &&
      (!agent || heading === agent || heading?.startsWith(`${agent} `))
    ) {
      sections.push(section)
      if (sections.length === count) break
    }
  }
  return sections.map((section, index) => {
    const block = body.slice(section.index + section[0].length + 1, sections[index + 1]?.index)
    return readPreview(block.replace(/^Workflow receipt: [^\n]*\n/, ''))
  })
}

function idle(stopReason: string, message?: string): SubagentState {
  return { kind: 'idle', stopReason, error: message ? { message } : null, tokens: null }
}

function stateOf(status: unknown, error?: string): SubagentState | undefined {
  switch (status) {
    case 'pending':
    case 'queued':
    case 'running':
    case 'detached':
      return { kind: 'running' }
    case 'paused':
      return { kind: 'requires_action' }
    case 'stopped':
    case 'cancelled':
      return idle('cancelled')
    case 'failed':
    case 'rejected':
      return idle('error', error ?? `Subagent ${status}`)
    case 'complete':
    case 'completed':
    case 'partial':
      return idle('end_turn')
    default:
      return undefined
  }
}

function usageOf(usage: Fields, progress: Fields): Telemetry['usageSnapshot'] {
  const input = number(usage.input ?? progress.inputTokens)
  const output = number(usage.output ?? progress.outputTokens)
  const cacheRead = number(usage.cacheRead ?? progress.cacheRead)
  const cacheWrite = number(usage.cacheWrite ?? progress.cacheWrite)
  const reportedTotal = number(usage.total ?? progress.tokens)
  const unsplit = input === undefined && output === undefined ? (reportedTotal ?? 0) : 0
  const total = unsplit || (input ?? 0) + (output ?? 0) + (cacheRead ?? 0) + (cacheWrite ?? 0)
  const tokens =
    total > 0 || [input, output, cacheRead, cacheWrite].some((value) => value !== undefined)
      ? {
          total,
          input: input ?? unsplit,
          output: output ?? 0,
          cacheRead: cacheRead ?? null,
          cacheWrite: cacheWrite ?? null,
          thought: null,
        }
      : null
  const amount = number(usage.cost ?? progress.cost)
  return tokens || amount !== undefined
    ? { tokens, cost: amount === undefined ? null : { amount, currency: 'USD' } }
    : undefined
}

function stepsOf(progress: Fields): SubagentLiveStep[] | undefined {
  if (!Array.isArray(progress.recentTools)) return undefined
  const tools = rows(progress.recentTools).slice(-6)
  return tools.flatMap((tool, index) => {
    const title = text(tool.title ?? tool.tool ?? tool.name)
    if (!title) return []
    const startedAt = number(tool.startedAt ?? tool.startMs)
    const detail = text(tool.detail ?? tool.args)?.slice(0, PREVIEW_LENGTH)
    const status =
      tool.status === 'in_progress'
        ? 'in_progress'
        : tool.status === 'failed' || tool.isError === true
          ? 'failed'
          : 'completed'
    return [
      {
        id:
          text(tool.id ?? tool.toolCallId) ??
          `${title}:${tool.endMs ?? startedAt ?? (number(progress.toolCount) ?? tools.length) - tools.length + index}`,
        title,
        status,
        ...(startedAt !== undefined ? { startedAt } : {}),
        ...(detail ? { detail } : {}),
      },
    ]
  })
}

function preview(value: string | undefined): string | undefined {
  return value?.slice(0, PREVIEW_LENGTH)
}

function runKey(row: Fields): string | undefined {
  return text(row.runId) ?? text(row.asyncId)
}

function childKey(row: Fields): string | undefined {
  return text(row.workflowKey) ?? text(row.childId)
}

function taskInputs(input: Fields): { kind: 'parallel' | 'chain'; tasks: Fields[] } | null {
  const parallel = input.tasks ?? fields(input.args).tasks ?? input.parallel
  const source = parallel ?? input.chain
  return Array.isArray(source)
    ? { kind: parallel == null ? 'chain' : 'parallel', tasks: rows(source) }
    : null
}

export function subagentToolTitle(args: unknown): string {
  const input = fields(args)
  if (input.action !== undefined) return 'subagent'
  const batch = taskInputs(input)
  if (batch) return `subagent - ${batch.kind} (${batch.tasks.length})`
  const label = text(input.agent) ?? (input.workflow !== undefined ? 'workflow' : undefined)
  return label ? `subagent - ${label}` : 'subagent'
}

export function subagentWidget(
  key: string | undefined,
  lines: unknown,
): { raw: string | null; cleared: boolean } | null {
  const raw =
    Array.isArray(lines) && lines.every((line) => typeof line === 'string')
      ? lines.join('')
      : typeof lines === 'string'
        ? lines
        : null
  if (raw?.startsWith(SNAPSHOT_PREFIX))
    return { raw: raw.slice(SNAPSHOT_PREFIX.length), cleared: false }
  if (key !== 'subagent-async' && key !== 'subagent-fleet-status') return null
  return { raw: null, cleared: key === 'subagent-async' && (lines == null || raw === '') }
}

interface Run {
  id: string
  telemetry: Telemetry
  state?: SubagentState
  sentAt: number | null
  timer: ReturnType<typeof setTimeout> | null
  identified: boolean
}

interface Call {
  args: Fields
  runs: Map<string, Run>
}

interface AsyncStatus {
  runId: string
  dir: string
  targets: Map<Run, string | null>
  readAt: number
  request?: Promise<Fields | null>
}

interface Report {
  slot: string
  keys: string[]
  telemetry: Telemetry
  detached?: boolean
  root?: string
  step?: string
}

function toolReports(
  call: Call,
  details: Fields,
  content: string | undefined,
  ended: boolean,
  failed: boolean,
): Report[] {
  const workflow = fields(details.workflowChildren)
  const root = runKey(details) ?? text(workflow.workflowRunId)
  const isWorkflow = details.mode === 'workflow'
  const children = rows(
    Array.isArray(details.workflowChildren) ? details.workflowChildren : workflow.children,
  )
  const results = rows(details.results)
  const progress = rows(details.progress)
  const reports = new Map<string, Fields>()
  for (const list of [children, results, progress]) {
    list.forEach((row, index) => {
      const slot = childKey(row) ?? text(row.id) ?? String(number(row.index) ?? index)
      const fromResult = list === results
      const activity =
        list === progress ? row : { ...fields(row.activity), ...fields(row.progress) }
      const previous = reports.get(slot)
      reports.set(slot, {
        ...previous,
        ...row,
        progress: { ...fields(previous?.progress), ...activity },
        hasResult: fromResult || previous?.hasResult === true,
      })
    })
  }
  if (reports.size === 0 && ended && root && !failed) reports.set('0', { status: 'running' })
  const tasks = taskInputs(call.args)?.tasks
  return [...reports]
    .map(([slot, row]) => {
      const progress = fields(row.progress)
      // The parallel workflow names its children task-1, task-2, etc., even in partial reports.
      const taskNumber = /^task-(\d+)$/.exec(slot)?.[1]
      const index =
        taskNumber === undefined ? (number(row.index) ?? Number(slot)) : Number(taskNumber) - 1
      const args = tasks?.[index] ?? call.args
      const role = text(row.agent) ?? text(progress.agent) ?? text(args.agent)
      const reportedPrompt = text(row.task) ?? text(progress.task)
      const prompt =
        reportedPrompt === '[prompt redacted]'
          ? text(args.task)
          : (reportedPrompt ?? text(args.task))
      const output =
        text(row.finalOutput) ?? text(row.output) ?? text(row.summary) ?? text(row.error)
      const error = text(row.error) ?? (failed ? content : undefined)
      const status = row.stopped === true ? 'stopped' : (row.status ?? row.state)
      const detached =
        row.detached === true || status === 'detached' || progress.status === 'detached'
      const fallback =
        ended && row.hasResult === true
          ? row.success === false ||
            (typeof row.exitCode === 'number' && row.exitCode !== 0) ||
            failed
            ? 'failed'
            : 'completed'
          : 'running'
      const state =
        stateOf(
          detached
            ? 'detached'
            : ended &&
                row.hasResult === true &&
                status === 'running' &&
                details.asyncId === undefined &&
                !isWorkflow
              ? fallback
              : status,
          error,
        ) ?? stateOf(fallback, error)!
      const key = runKey(row)
      const child = childKey(row) ?? (isWorkflow ? text(row.id) : undefined)
      const canonical = root && child && isWorkflow ? `${root}:${child}` : undefined
      const keys = [
        canonical,
        key,
        root && !isWorkflow && reports.size === 1 && slot === '0' ? root : undefined,
      ].filter((id): id is string => id !== undefined)
      const recentOutput = Array.isArray(progress.recentOutput)
        ? text(progress.recentOutput.at(-1))
        : undefined
      return {
        slot,
        keys,
        detached,
        telemetry: {
          state,
          title: text(row.label) ?? role,
          role,
          model: text(row.model) ?? text(progress.model),
          thinking: text(row.thinking) ?? text(progress.thinking),
          prompt,
          startedAt: number(row.startedAt ?? progress.startedAt),
          lastActivityAt: number(progress.lastActivityAt ?? row.lastActivityAt),
          activityLabel: text(
            progress.currentTool ?? row.currentTool ?? progress.activityState ?? row.activityState,
          ),
          preview: preview(
            output ??
              recentOutput ??
              (reports.size === 1 && content !== '(running...)' ? content : undefined),
          ),
          turnCount: number(progress.turnCount ?? row.turnCount ?? fields(row.usage).turns),
          toolCount: number(progress.toolCount ?? row.toolCount),
          recentSteps: stepsOf(progress),
          usageSnapshot: usageOf(fields(row.usage), progress),
          output: state.kind === 'idle' && output ? cutToolOutput(output) : undefined,
        },
      }
    })
    .map((report) =>
      isWorkflow && !children.length && !results.length && !progress.length && root
        ? { ...report, keys: [root] }
        : report,
    )
}

function snapshotReports(runs: Fields[]): Report[] {
  const reports: Report[] = []
  const visit = (node: Fields, root?: string): void => {
    const id = text(node.id)
    if (!id || node.kind === 'host-step') return
    const children = rows(node.children).filter((child) => child.kind !== 'host-step')
    if (children.length && (node.kind === 'workflow' || children.length > 1)) {
      for (const child of children) visit(child, root ?? id)
      return
    }
    const state = stateOf(node.state, text(node.error))
    if (!state) return
    const step = node.kind === 'subagent' && children[0]?.kind === 'step' ? children[0] : undefined
    const details = { ...node, ...step }
    const activity = { ...fields(node.activity), ...fields(step?.activity) }
    const key = root ? `${root}:${id}` : id
    reports.push({
      slot: key,
      keys: [key],
      root: root ?? id,
      step: root ? id : undefined,
      telemetry: {
        state,
        title: text(node.label),
        role: text(details.agent),
        model: text(details.model),
        thinking: text(details.thinking),
        startedAt: number(node.startedAt),
        lastActivityAt: number(activity.lastActivityAt),
        activityLabel: text(activity.currentTool) ?? text(activity.state),
        turnCount: number(activity.turnCount),
        toolCount: number(activity.toolCount),
        preview: preview(text(details.progressText)),
      },
    })
  }
  for (const run of runs) visit(run)
  return reports
}

export class PiSubagents {
  private readonly runs = new Map<string, Run>()
  private readonly calls = new Map<string, Call>()
  private readonly workflowLaunches = new Map<string, Run>()
  private readonly asyncStatuses = new Map<string, AsyncStatus>()
  private snapshotRuns = new Set<Run>()
  private snapshot: { reports: Report[]; complete: boolean } | null = null

  constructor(
    private readonly sessionId: () => string,
    private readonly publish: (effect: SubagentEffect) => void,
    private readonly readAsyncStatus?: (
      asyncDir: string,
      expectedRunId: string,
    ) => Promise<Fields | null>,
  ) {}

  start(callId: string, args: unknown): void {
    this.calls.set(callId, { args: fields(args), runs: new Map() })
  }

  tool(
    callId: string,
    result: PiToolResult | undefined,
    ended: boolean,
    failed = false,
  ): string | undefined {
    const call = this.calls.get(callId)
    if (!call) return undefined
    const details = fields(result?.details)
    if (ended) this.calls.delete(callId)
    if (call.args.action !== undefined || details.mode === 'management') return undefined
    const content = blockText(result?.content)
    const reports = toolReports(call, details, content, ended, failed)
    const root = runKey(details) ?? text(fields(details.workflowChildren).workflowRunId)
    const dir = ended ? text(details.asyncDir) : undefined
    const status = root && dir ? this.trackAsyncDir(root, dir) : undefined
    const launch =
      ended &&
      (reports.some((report) => report.detached) ||
        (root &&
          reports.length === 1 &&
          reports[0]?.keys[0] === root &&
          reports[0].telemetry.state?.kind === 'running' &&
          !rows(details.results).length))
    const summary: string[] = []
    const matched = new Set<Run>()
    for (const { slot, keys, telemetry } of reports) {
      if (launch && details.mode === 'workflow' && root && keys[0] === root) {
        const prefix = `${root}:`
        const children = [...this.runs].filter(([key]) => key.startsWith(prefix))
        if (children.length) {
          for (const [key, child] of children) status?.targets.set(child, key.slice(prefix.length))
          continue
        }
      }
      const run = this.identify(keys, `${callId}:${slot}`, call.runs.get(slot))
      call.runs.set(slot, run)
      if (details.mode === 'workflow') {
        if (launch && root && keys[0] === root) this.workflowLaunches.set(root, run)
        else status?.targets.set(run, slot)
      } else if (root && keys.includes(root)) {
        status?.targets.set(run, null)
      }
      matched.add(run)
      const defer = !ended && !run.identified && this.snapshotRuns.size > 0 && run.sentAt === null
      this.update(run, telemetry, ended, defer)
      if (telemetry.state?.kind === 'idle') {
        const label = telemetry.title ?? 'Subagent'
        const status = telemetry.state.error
          ? 'failed'
          : telemetry.state.stopReason === 'cancelled'
            ? 'cancelled'
            : 'completed'
        const snippet = telemetry.preview ?? telemetry.state.error?.message
        summary.push(`- ${label}: ${status}${snippet ? ` - ${snippet}` : ''}`)
      }
    }
    if (ended && !launch) {
      for (const run of call.runs.values()) {
        if (!matched.has(run) && run.state?.kind !== 'idle') {
          this.update(
            run,
            {
              state: failed ? idle('error', content ?? 'Subagent failed') : idle('end_turn'),
              output: text(run.telemetry.preview),
            },
            true,
          )
        }
      }
    }
    if (status) this.refreshAsyncStatus(status)
    if (this.snapshot) this.applySnapshot(this.snapshot)
    return !content && summary.length ? summary.join('\n') : undefined
  }

  notify(message: PiMessage): void {
    const custom = fields(message)
    if (message.role !== 'custom' || custom.customType !== 'subagent-notify') return
    const details = fields(message.details)
    const listed = rows(details.runs)
    const content = blockText(message.content)
    const fallback = content?.match(
      /^(?:Background task|Detached foreground task) (completed|failed|paused|stopped): \*\*(.+?)\*\*[\s\S]*?^Run ID: (\S+)/m,
    )
    const notices = listed.length
      ? listed
      : runKey(details)
        ? [details]
        : fallback
          ? [{ status: fallback[1], agent: fallback[2], runId: fallback[3] }]
          : []
    const previews = parseNotifyPreviews(content, notices.length)
    for (const [index, notice] of notices.entries()) {
      const root = runKey(notice)
      if (!root) continue
      const children = rows(notice.childOutputs ?? notice.childRuns)
      if (children.length) {
        const dir = text(notice.asyncDir)
        const status = dir ? this.trackAsyncDir(root, dir) : this.asyncStatuses.get(root)
        for (const child of children) this.finishNotice(child, root)
        if (status) this.refreshAsyncStatus(status, true)
      } else {
        this.finishNotice(
          notice,
          text(notice.workflowRunId) === root ? undefined : text(notice.workflowRunId),
          previews[index],
        )
      }
    }
  }

  widget(widget: NonNullable<ReturnType<typeof subagentWidget>>): void {
    if (widget.cleared) {
      this.applySnapshot({ reports: [], complete: true })
    } else if (widget.raw !== null) {
      let data: Fields
      try {
        data = fields(JSON.parse(widget.raw))
      } catch {
        return
      }
      if (data.kind !== 'pi-subagents.async-status-snapshot' || !Array.isArray(data.runs)) return
      const omitted = fields(data.omitted)
      this.applySnapshot({
        reports: snapshotReports(rows(data.runs)),
        complete: !omitted.runs && !omitted.children,
      })
    }
  }

  stop(): void {
    for (const run of new Set(this.runs.values())) {
      if (run.sentAt !== null && run.state?.kind !== 'idle') {
        this.update(run, { state: idle('cancelled') }, true)
      }
      if (run.timer) clearTimeout(run.timer)
    }
    for (const status of this.asyncStatuses.values()) delete status.request
    this.asyncStatuses.clear()
    this.calls.clear()
    this.workflowLaunches.clear()
    this.snapshotRuns.clear()
    this.snapshot = null
  }

  private finishNotice(row: Fields, root?: string, content?: string): void {
    const id = runKey(row)
    const child = childKey(row)
    const keys = [
      root && child ? `${root}:${child}` : undefined,
      id === 'unavailable' ? undefined : id,
    ].filter((key): key is string => key !== undefined)
    const state = stateOf(row.status ?? row.state, text(row.error))
    if (!keys.length || !state || state.kind === 'running') return
    const run = this.identify(keys, keys[0]!)
    const output = text(row.resultPreview ?? row.summary ?? row.preview ?? row.output) ?? content
    this.update(
      run,
      {
        state,
        role: text(row.agent),
        title: run.telemetry.title ?? text(row.agent),
        preview: run.telemetry.output ? undefined : preview(output),
        output: !run.telemetry.output && output ? cutToolOutput(output) : undefined,
        usageSnapshot: usageOf(fields(row.usage), {}),
      },
      true,
    )
    const dir = text(row.asyncDir)
    const status =
      dir && id && id !== 'unavailable'
        ? this.trackAsyncDir(id, dir)
        : this.asyncStatuses.get(root ?? keys[0]!)
    if (status) {
      status.targets.set(run, dir || !root ? null : (child ?? null))
      if (dir || !root) this.refreshAsyncStatus(status, true)
    }
  }

  private trackAsyncDir(runId: string, dir: string): AsyncStatus {
    const known = this.asyncStatuses.get(runId)
    if (known?.dir === dir) return known
    if (known) delete known.request
    const status = {
      runId,
      dir,
      targets: known?.targets ?? new Map<Run, string | null>(),
      readAt: -Infinity,
    }
    this.asyncStatuses.set(runId, status)
    return status
  }

  private refreshAsyncStatus(source: AsyncStatus, immediate = false): void {
    const now = Date.now()
    if (!this.readAsyncStatus || (!immediate && now - source.readAt < STATUS_UPDATE_MS)) return
    source.readAt = now
    const request = this.readAsyncStatus(source.dir, source.runId)
    source.request = request
    void request
      .then((status) => {
        if (!status || source.request !== request) return
        const steps = rows(status.steps)
        for (const [run, key] of source.targets) {
          const step =
            key === null
              ? steps.at(-1)
              : steps.find((row, index) =>
                  [childKey(row), runKey(row), `step:${number(row.index) ?? index}`].includes(key),
                )
          const tokens = fields((key === null ? status.totalTokens : undefined) ?? step?.tokens)
          const cost = fields((key === null ? status.totalCost : undefined) ?? step?.totalCost)
          const recentOutput = Array.isArray(step?.recentOutput)
            ? text(step.recentOutput.findLast((line) => text(line)))
            : undefined
          this.update(run, {
            preview: run.telemetry.preview
              ? undefined
              : preview(recentOutput ?? text(step?.progressText)),
            recentSteps: stepsOf(step ?? {}),
            usageSnapshot: usageOf({ ...tokens, cost: cost.costUsd }, cost),
          })
        }
      })
      .catch(() => {})
  }

  private identify(keys: string[], fallback: string, previous?: Run): Run {
    const known = keys.map((key) => this.runs.get(key)).find((run) => run !== undefined)
    const key = keys[0] ?? fallback
    if (known && previous && known !== previous && !previous.identified) {
      const carried = previous.telemetry
      this.runs.delete(fallback)
      if (previous.sentAt !== null) {
        this.update(
          previous,
          { state: idle('cancelled'), usageSnapshot: { tokens: null, cost: null } },
          true,
        )
      }
      this.update(
        known,
        {
          ...carried,
          ...known.telemetry,
          usageSnapshot: carried.usageSnapshot,
        },
        true,
      )
    }
    let run = known ?? previous
    if (!run) {
      for (const [root, launch] of this.workflowLaunches) {
        if (!key.startsWith(`${root}:`)) continue
        run = launch
        this.workflowLaunches.delete(root)
        break
      }
    }
    run ??= this.runs.get(key) ?? {
      id: `pi-subagent:${this.sessionId()}:${key}`,
      telemetry: {},
      sentAt: null,
      timer: null,
      identified: false,
    }
    run.identified ||= keys.length > 0
    this.runs.set(key, run)
    for (const alias of keys) this.runs.set(alias, run)
    return run
  }

  private applySnapshot(snapshot: NonNullable<PiSubagents['snapshot']>): void {
    const current = new Set<Run>()
    const pending: Report[] = []
    const unresolved = [...this.calls.values()].some((call) =>
      [...call.runs.values()].some((run) => !run.identified),
    )
    for (const report of snapshot.reports) {
      if (unresolved && !this.runs.has(report.slot)) {
        // An unidentified foreground child can claim this id on its next update.
        pending.push(report)
        continue
      }
      const run = this.identify(report.keys, report.slot)
      current.add(run)
      this.update(run, report.telemetry)
      const status = this.asyncStatuses.get(report.root ?? report.slot)
      if (status) {
        status.targets.set(run, report.step ?? null)
        this.refreshAsyncStatus(status)
      }
    }
    if (snapshot.complete) {
      const foreground = new Set(
        [...this.calls.values()].flatMap((call) => [...call.runs.values()]),
      )
      for (const run of this.snapshotRuns) {
        if (!current.has(run) && !foreground.has(run) && run.state?.kind !== 'idle') {
          this.update(run, { state: idle('end_turn') }, true)
        }
      }
    } else {
      for (const run of this.snapshotRuns) current.add(run)
    }
    this.snapshotRuns = current
    this.snapshot = pending.length ? { reports: pending, complete: false } : null
  }

  private update(run: Run, telemetry: Telemetry, flush = false, defer = false): void {
    if (run.state?.kind === 'idle' && telemetry.state && telemetry.state.kind !== 'idle') return
    const before = run.telemetry
    const activityAt = telemetry.lastActivityAt
    if (activityAt != null && before.lastActivityAt != null && activityAt < before.lastActivityAt) {
      return
    }
    const next = { ...before }
    for (const key of Object.keys(telemetry) as (keyof Telemetry)[]) {
      if (telemetry[key] !== undefined) Object.assign(next, { [key]: telemetry[key] })
    }
    if (telemetry.usageSnapshot) {
      next.usageSnapshot = mergeSubagentUsage(before.usageSnapshot, telemetry.usageSnapshot)
    }
    if (JSON.stringify(before) === JSON.stringify(next) && (defer || run.sentAt !== null)) return
    const transition = JSON.stringify(run.state) !== JSON.stringify(next.state)
    run.telemetry = next
    run.state = next.state
    if (defer) return
    const elapsed = run.sentAt === null ? UPDATE_MS : Date.now() - run.sentAt
    if (flush || transition || elapsed >= UPDATE_MS) this.send(run)
    else run.timer ??= setTimeout(() => this.send(run), UPDATE_MS - elapsed)
  }

  private send(run: Run): void {
    if (run.timer) clearTimeout(run.timer)
    run.timer = null
    run.sentAt = Date.now()
    this.publish({ kind: 'subagent', sessionId: run.id, ...run.telemetry })
  }
}
