import { describe, expect, it } from 'vitest'
import { searchResultHref, searchResultTypeKey } from './search-results'

describe('global search destinations', () => {
  it('uses result type even when a recording has an adapter', () => {
    expect(searchResultTypeKey('recording')).toBe('shell.searchType.recording')
    expect(searchResultTypeKey('adapter')).toBe('shell.searchType.source')
    expect(searchResultTypeKey('resource')).toBe('shell.searchType.resource')
    expect(searchResultTypeKey('workflow')).toBe('shell.searchType.workflow')
    expect(searchResultHref({ type: 'recording', id: 'rec_1', adapter_id: 'soop' })).toBe('/recordings/rec_1')
    expect(searchResultHref({ type: 'adapter', id: 'soop' })).toBe('/sources/soop')
    expect(searchResultHref({ type: 'resource', adapter_id: 'soop' })).toBe('/sources/soop?tab=resources')
    expect(searchResultHref({ type: 'workflow', workflow_id: 'job' })).toBe('/workflows/job')
  })
})
