import { createContext, useCallback, useContext, useEffect, useState } from 'react'
import { channelChoice, type SourceChoice } from './source-links'

// A handoff is local to the authenticated shell. Only a reviewed public ID can
// survive navigation. Do not retain raw URLs, credentials, form or preview data.
export type SourceDraft = { destination: '/' | '/new' | '/watches/new'; choice: SourceChoice }
export const DraftContext = createContext<{ draft?: SourceDraft; setDraft: (draft?: SourceDraft) => void }>({ setDraft: () => {} })
const lifetime = 5 * 60_000

export function publicDraft(destination: SourceDraft['destination'], adapterId: string, value?: string): SourceDraft | undefined {
  const choice = value && channelChoice(adapterId, value)
  if (choice) return { destination, choice }
}

export function useDraftStore() {
  const [pending, setPending] = useState<{ item: SourceDraft; expires: number }>()
  const setDraft = useCallback((draft?: SourceDraft) => {
    const item = draft && publicDraft(draft.destination, draft.choice.adapterId, draft.choice.value)
    setPending(item ? { item, expires: Date.now() + lifetime } : undefined)
  }, [])
  useEffect(() => {
    if (!pending) return
    const timer = window.setTimeout(() => setPending(undefined), Math.max(0, pending.expires - Date.now()))
    const expire = () => { if (Date.now() >= pending.expires) setPending(undefined) }
    document.addEventListener('visibilitychange', expire)
    return () => { window.clearTimeout(timer); document.removeEventListener('visibilitychange', expire) }
  }, [pending])
  return { draft: pending?.item, setDraft }
}

export function useSourceDraft(destination?: SourceDraft['destination']) {
  const { draft, setDraft } = useContext(DraftContext)
  const [initial] = useState(() => draft && draft.destination === destination ? draft.choice : undefined)
  useEffect(() => { if (destination) setDraft() }, [setDraft, destination])
  return initial
}
