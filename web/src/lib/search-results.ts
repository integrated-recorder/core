import type { SearchResult } from '@/types/api'

export function searchResultHref(item: SearchResult) {
  const encode = encodeURIComponent
  if (item.type === 'recording') return `/recordings/${encode(item.id ?? '')}`
  if (item.type === 'adapter') return `/sources/${encode(item.id ?? item.adapter_id ?? '')}`
  if (item.type === 'workflow') return `/workflows/${encode(item.workflow_id ?? item.id ?? '')}`
  return item.adapter_id ? `/sources/${encode(item.adapter_id)}?tab=resources` : '/sources'
}

export function searchResultTypeKey(type: SearchResult['type']) {
  switch (type) {
    case 'recording': return 'shell.searchType.recording'
    case 'adapter': return 'shell.searchType.source'
    case 'resource': return 'shell.searchType.resource'
    case 'workflow': return 'shell.searchType.workflow'
  }
}
