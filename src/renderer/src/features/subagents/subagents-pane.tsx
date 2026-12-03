import { memo, useEffect, useId, useLayoutEffect, useRef, useState } from 'react'
import {
  AlertCircleIcon,
  ArrowDown01Icon,
  ArrowUpRight01Icon,
  Clock01Icon,
  StopIcon,
  Tick02Icon,
} from '@hugeicons/core-free-icons'
import { useTranslation } from 'react-i18next'
import { useShallow } from 'zustand/react/shallow'
import type { SessionSummary } from '@shared/agent-host'
import type { SessionUsage } from '@shared/thread'
import { Button } from '@renderer/components/ui/button'
import { RingSpinner } from '@renderer/components/ui/spinner'
import { toast } from '@renderer/components/ui/toast'
import { childrenOf } from '@renderer/features/board/board-model'
import {
  useLoadSubagent,
  useSubagentDigests,
  type SubagentDigestOf,
} from '@renderer/features/session/subagent/progress'
import { PaneBody, PaneEmpty, PaneIcon } from '@renderer/features/shell/panel-button'
import { SURFACE_ICON } from '@renderer/features/shell/surface-rows'
import { useTokenUnit } from '@renderer/hooks/use-token-unit'
import { money, relativePath, shortDuration, tokens, turnCost } from '@renderer/lib/format'
import { errorMessage, host, hostAt, sessionHost } from '@renderer/lib/host'
import { useSeconds } from '@renderer/lib/use-now'
import { sessionTitle, useSessionsStore } from '@renderer/stores/sessions'
import { openSession, useViewStore } from '@renderer/stores/view'
import {
  recentSubagentSteps,
  subagentCounts,
  subagentsOf,
  subagentStatus,
  subagentUsage,
  subagentUsageRevision,
  subagentUsageTotals,
  type PaneStep,
} from './subagents-model'
import './subagents-pane.css'

const STALE_MS = 30_000

type Reveal = NonNullable<ReturnType<typeof useViewStore.getState>['subagentPaneReveal']>

export default function SubagentsPane({
  sessionId,
  projectPath,
}: {
  sessionId: string
  projectPath: string
}) {
  const { t } = useTranslation('session')
  const children = useSessionsStore(
    useShallow((s) => subagentsOf(childrenOf(s.byId, sessionId), sessionId)),
  )
  const selectIds = useShallow((children: readonly SessionSummary[]) =>
    children.map(({ id }) => id),
  )
  const ids = selectIds(children)
  const digests = useSubagentDigests(ids)
  const counts = subagentCounts(children, sessionId)
  const active = counts.running + counts.waiting
  const usageRevision = subagentUsageRevision(children)
  const hostId = sessionHost(sessionId)
  const list = useRef<HTMLUListElement>(null)
  const [inView, setInView] = useState<ReadonlySet<string>>(() => new Set())
  const [stored, setStored] = useState<Record<string, SessionUsage | null>>({})
  useEffect(() => {
    const root = list.current
    if (!root) return
    const observer = new IntersectionObserver(
      (entries) => {
        setInView((previous) => {
          const next = new Set(ids.filter((id) => previous.has(id)))
          for (const entry of entries) {
            const id = (entry.target as HTMLElement).dataset.sessionId!
            if (entry.isIntersecting) next.add(id)
            else next.delete(id)
          }
          return next
        })
      },
      { root, rootMargin: '50% 0px' },
    )
    for (const card of root.children) observer.observe(card)
    return () => observer.disconnect()
  }, [ids])
  useEffect(() => {
    if (!ids.length) return
    let current = true
    void hostAt(hostId, 'sessions.usages', { sessionIds: ids })
      .then(({ sessions }) => {
        if (current)
          setStored(Object.fromEntries(sessions.map(({ sessionId, usage }) => [sessionId, usage])))
      })
      .catch((error: unknown) => {
        if (current) console.warn(`Could not read sub-agent usage: ${errorMessage(error)}`)
      })
    return () => {
      current = false
    }
  }, [hostId, ids, active, counts.completed, usageRevision])
  const usages = children.map((child) => {
    const data = digests[child.id]!
    const saved = stored[child.id]
    return subagentUsage(
      saved,
      saved && (data.updatedAt ?? 0) < child.updatedAt ? null : data.usage,
    )
  })
  const reveal = useViewStore((s) =>
    s.subagentPaneReveal?.panel === sessionId ? s.subagentPaneReveal : null,
  )
  const [selection, setSelection] = useState<{ id: string | null; request: Reveal | null }>()
  if (reveal && reveal !== selection?.request) {
    setSelection({ id: reveal.childId, request: reveal })
  }
  const expanded = selection
    ? selection.id
    : (children.find((child) => subagentStatus(child) === 'running')?.id ??
      children.find((child) => subagentStatus(child) === 'waiting')?.id)
  return (
    <PaneBody>
      {children.length === 0 ? (
        <PaneEmpty
          icon={<PaneIcon icon={SURFACE_ICON.subagents} size={20} />}
          title={t('subagent.pane.emptyTitle')}
          text={t('subagent.pane.emptyText')}
        />
      ) : (
        <>
          <FleetSummary counts={counts} usages={usages} />
          <ul ref={list} className="ksa-list">
            {children.map((child, i) => (
              <MonitorCard
                key={child.id}
                child={child}
                projectPath={projectPath}
                data={digests[child.id]!}
                usage={usages[i] ?? null}
                inView={inView.has(child.id)}
                expanded={expanded === child.id}
                highlighted={selection?.request?.childId === child.id}
                reveal={reveal?.childId === child.id ? reveal : null}
                onSelect={setSelection}
              />
            ))}
          </ul>
        </>
      )}
    </PaneBody>
  )
}

const FLEET_TONE = {
  running: '',
  completed: '',
  waiting: 'text-warning',
  failed: 'text-danger',
  cancelled: '',
} as const
const FLEET_STATUSES = ['running', 'completed', 'waiting', 'failed', 'cancelled'] as const

function FleetSummary({
  counts,
  usages,
}: {
  counts: ReturnType<typeof subagentCounts>
  usages: readonly (SessionUsage | null)[]
}) {
  const { t } = useTranslation('session')
  const shown = FLEET_STATUSES.filter(
    (status) => status === 'running' || status === 'completed' || counts[status] > 0,
  )
  return (
    <div className="ksa-summary">
      <div className="ksa-summary__counts">
        {shown.map((status, i) => (
          <span className={FLEET_TONE[status]} key={status}>
            {i > 0 && t('summary.separator')}
            {t(`subagent.pane.${status}Count`, { count: counts[status] })}
          </span>
        ))}
      </div>
      <UsageLine {...subagentUsageTotals(usages)} className="font-medium text-primary" />
    </div>
  )
}

function UsageLine({
  tokens: total,
  costs,
  fields = [],
  className,
}: {
  tokens: number | null
  costs: NonNullable<SessionUsage['cost']>[]
  fields?: readonly (string | null)[]
  className?: string
}) {
  const { t } = useTranslation('session')
  const unit = useTokenUnit()
  const parts = [
    ...fields,
    total === null ? null : t('subagent.pane.tokens', { tokens: tokens(total, unit) }),
    ...costs.map(({ amount, currency }) =>
      currency === 'USD' ? turnCost(amount) : money(amount, currency),
    ),
  ].filter(Boolean)
  return parts.length ? (
    <span className={className}>{parts.join(t('summary.separator'))}</span>
  ) : null
}

const STATUS_TEXT = {
  waiting: 'status.needsApproval',
  failed: 'status.failed',
  running: 'status.running',
  completed: 'status.done',
  cancelled: 'status.cancelled',
} as const

const MonitorCard = memo(function MonitorCard({
  child,
  projectPath,
  data: { digest, info },
  usage,
  inView,
  expanded,
  highlighted,
  reveal,
  onSelect,
}: {
  child: SessionSummary
  projectPath: string
  data: SubagentDigestOf
  usage: SessionUsage | null
  inView: boolean
  expanded: boolean
  highlighted: boolean
  reveal: Reveal | null
  onSelect: (selection: { id: string | null; request: Reveal | null }) => void
}) {
  const { t } = useTranslation('session')
  const detailId = useId()
  const card = useRef<HTMLLIElement>(null)
  const header = useRef<HTMLButtonElement>(null)
  useLayoutEffect(() => {
    if (!reveal) return
    card.current?.scrollIntoView({ block: 'nearest' })
    header.current?.focus({ preventScroll: true })
    useViewStore.setState((s) =>
      s.subagentPaneReveal === reveal ? { subagentPaneReveal: null } : s,
    )
  }, [reveal])

  const status = subagentStatus(
    child,
    info?.stopReason ?? digest?.stopReason ?? child.lastTurn?.reason,
  )
  const active = status === 'running' || status === 'waiting'
  useLoadSubagent(child, active || expanded || inView, { retainWatch: expanded })
  const startedAt = child.turnStartedAt ?? (digest?.durationMs == null ? child.createdAt : null)
  const lastActivityAt =
    child.lastActivityAt == null || (info?.lastActivityAt ?? 0) > child.lastActivityAt
      ? info?.lastActivityAt
      : child.lastActivityAt
  const activitySince = lastActivityAt ?? startedAt
  const title = sessionTitle(child)
  const role =
    info?.role || (child.description && child.description.length <= 32 ? child.description : null)
  const identity = [info?.model ?? child.model, info?.thinking, child.agentWorktree?.branch]
    .filter(Boolean)
    .join(t('summary.separator'))
  const toolCount = info?.toolCount ?? digest?.tools
  const usageParts = [
    info?.turnCount == null ? null : t('subagent.pane.turn', { count: info.turnCount }),
    toolCount == null ? null : t('subagent.tools', { count: toolCount }),
  ]
  const steps = recentSubagentSteps(info?.recentSteps, digest?.steps)
  const activity =
    info?.activityLabel ||
    child.activity?.title ||
    steps.at(-1)?.title ||
    t(status === 'running' ? 'subagent.pane.starting' : STATUS_TEXT[status])
  const preview = info?.preview?.trim() || digest?.preview

  return (
    <li
      ref={card}
      className="ksa-card"
      data-session-id={child.id}
      data-revealed={highlighted || undefined}
    >
      <button
        ref={header}
        className="ksa-card__header"
        type="button"
        aria-expanded={expanded}
        aria-controls={detailId}
        onClick={() => onSelect({ id: expanded ? null : child.id, request: null })}
      >
        <span className="ksa-card__name">
          {role && (
            <span className="ksa-role truncate" title={role}>
              {role}
            </span>
          )}
          <span className="truncate" title={title}>
            {title}
          </span>
        </span>
        <span className="ksa-card__end">
          {status === 'running' && activitySince != null ? (
            <InactivityLabel since={activitySince} badge />
          ) : (
            <StatusBadge status={status} />
          )}
          {active && startedAt != null ? (
            <ElapsedClock since={startedAt} />
          ) : (
            !active && digest?.durationMs != null && <span>{shortDuration(digest.durationMs)}</span>
          )}
          <span className="ksa-card__chevron">
            <PaneIcon icon={ArrowDown01Icon} size={14} />
          </span>
        </span>
      </button>
      <div className="ksa-card__telemetry">
        {identity && (
          <span className="min-w-0 truncate" title={identity}>
            {identity}
          </span>
        )}
        <UsageLine
          className="ml-auto"
          tokens={usage?.tokens?.total ?? null}
          costs={usage?.cost ? [usage.cost] : []}
          fields={usageParts}
        />
      </div>
      <div className="ksa-activity">
        <div className="ksa-activity__step">
          <span className="min-w-0 truncate font-medium text-primary" title={activity}>
            {activity}
          </span>
          {status === 'running' && activitySince != null && (
            <InactivityLabel since={activitySince} />
          )}
        </div>
        {preview && (
          <p className="line-clamp-2 wrap-anywhere whitespace-pre-line" title={preview}>
            {preview}
          </p>
        )}
      </div>
      <div id={detailId} hidden={!expanded}>
        {expanded && (
          <CardDetails
            child={child}
            projectPath={projectPath}
            steps={steps}
            preview={preview}
            canStop={active && info?.canCancel === true}
          />
        )}
      </div>
    </li>
  )
})

function StatusBadge({ status }: { status: keyof typeof STATUS_TEXT }) {
  const { t } = useTranslation('session')
  return (
    <span className="ksa-status" data-status={status}>
      {status === 'running' && <RingSpinner aria-hidden className="motion-reduce:animate-none" />}
      {status === 'completed' && <PaneIcon icon={Tick02Icon} size={12} />}
      {(status === 'waiting' || status === 'failed') && (
        <PaneIcon icon={AlertCircleIcon} size={12} />
      )}
      {t(STATUS_TEXT[status])}
    </span>
  )
}

function ElapsedClock({ since }: { since: number }) {
  useTranslation('common')
  const elapsed = Math.max(0, useSeconds() - since)
  return <span>{shortDuration(elapsed - (elapsed % 1000))}</span>
}

function InactivityLabel({ since, badge = false }: { since: number; badge?: boolean }) {
  const { t } = useTranslation('session')
  const elapsed = Math.max(0, useSeconds() - since)
  const stale = elapsed >= STALE_MS
  const seconds = Math.floor(elapsed / 1000)
  if (badge && !stale) return <StatusBadge status="running" />
  return badge ? (
    <span className="ksa-status" data-status="stale">
      <PaneIcon icon={Clock01Icon} size={12} />
      {t('subagent.pane.inactive', { seconds })}
    </span>
  ) : (
    <span className={stale ? 'text-warning' : undefined}>
      {t(stale ? 'subagent.pane.noEvents' : 'subagent.pane.lastActive', { seconds })}
    </span>
  )
}

const STEP_TEXT = {
  pending: 'status.pending',
  in_progress: 'status.running',
  completed: 'status.done',
  failed: 'status.failed',
  cancelled: 'status.cancelled',
  waiting: 'status.needsApproval',
} as const

function CardDetails({
  child,
  projectPath,
  steps,
  preview,
  canStop,
}: {
  child: SessionSummary
  projectPath: string
  steps: PaneStep[]
  preview?: string | null
  canStop: boolean
}) {
  const { t } = useTranslation('session')
  const [stopping, setStopping] = useState(false)
  const stop = async () => {
    setStopping(true)
    try {
      await host('sessions.cancel', { sessionId: child.id })
    } catch (error) {
      toast(t('subagent.pane.stopFailed'), undefined, {
        tone: 'warning',
        description: errorMessage(error),
      })
    } finally {
      setStopping(false)
    }
  }
  return (
    <div className="ksa-details">
      {steps.length > 0 && (
        <>
          <b>{t('subagent.pane.recentSteps')}</b>
          <ol className="ksa-steps">
            {steps.map((step) => (
              <li key={step.id} className="ksa-step">
                <span className="min-w-0">
                  <span className="block truncate font-medium text-primary" title={step.title}>
                    {step.title}
                  </span>
                  {step.detail && (
                    <span className="block truncate" title={step.detail}>
                      {relativePath(step.detail, projectPath)}
                    </span>
                  )}
                </span>
                <span className="ksa-status" data-status={step.status}>
                  {t(STEP_TEXT[step.status])}
                </span>
              </li>
            ))}
          </ol>
        </>
      )}
      {preview && (
        <>
          <b>{t('subagent.pane.latestOutput')}</b>
          <p className="ksa-output">{preview}</p>
        </>
      )}
      <div className="flex flex-wrap gap-2">
        <Button
          variant="outline"
          size="xs"
          onClick={() => openSession(child.id, child.projectPath)}
        >
          <PaneIcon icon={ArrowUpRight01Icon} size={14} />
          {t('subagent.pane.openFullView')}
        </Button>
        {canStop && (
          <Button
            variant="ghost"
            size="xs"
            className="text-danger"
            disabled={stopping}
            onClick={() => void stop()}
          >
            {stopping ? (
              <RingSpinner aria-hidden className="motion-reduce:animate-none" />
            ) : (
              <PaneIcon icon={StopIcon} size={14} />
            )}
            {t('subagentBar.stop')}
          </Button>
        )}
      </div>
    </div>
  )
}
