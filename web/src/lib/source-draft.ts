import { createContext, useContext, useEffect, useState } from 'react'
import type { SourceChoice } from './source-links'

// Keep a dashboard handoff in the authenticated shell, never in location,
// browser history, local storage, or a query key. Consume it on first mount.
export type SourceDraft = { destination: '/new' | '/watches/new'; choice: SourceChoice }
export const DraftContext = createContext<{ draft?: SourceDraft; setDraft: (draft?: SourceDraft) => void }>({ setDraft: () => {} })

export function useSourceDraft(destination: SourceDraft['destination']) {
  const { draft, setDraft } = useContext(DraftContext)
  const [initial] = useState(() => draft?.destination === destination ? draft.choice : undefined)
  useEffect(() => { setDraft(undefined) }, [setDraft])
  return initial
}
