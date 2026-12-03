import { useShallow } from 'zustand/react/shallow'
import { childrenOf } from '@renderer/features/board/board-model'
import { useSessionsStore } from '@renderer/stores/sessions'
import { subagentCounts } from './subagents-model'

export function useSubagentCounts(sessionId: string | null) {
  return useSessionsStore(
    useShallow((s) => subagentCounts(sessionId ? childrenOf(s.byId, sessionId) : [], sessionId)),
  )
}
