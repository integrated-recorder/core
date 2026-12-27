import type { useSourcePreview } from '@/hooks/use-source-preview'
import { acceptsSource, trustedSource, type SourceChoice } from '@/lib/source-links'
import { validateSchema } from '@/lib/schema'
import type { Adapter } from '@/types/api'

type Preview = ReturnType<typeof useSourcePreview>

// Keep multi-field and unreviewed inputs on the full schema form. The local
// recognizer has already pinned the destination before validation.
export function canQuickStart(adapter: Adapter, choice: SourceChoice) {
  const descriptor = adapter.descriptor
  const schema = descriptor?.input_schema
  return Boolean(descriptor && schema && trustedSource(adapter) && acceptsSource(adapter, choice) &&
    descriptor.capabilities?.includes('resolve') && schema.fields.length === 1 &&
    !schema.fields[0].visible_when && !schema.fields[0].persistence &&
    !descriptor.resource_types?.some(r => r.parent_types?.length || r.configuration_schema?.fields?.length) &&
    !Object.keys(validateSchema(schema, { [choice.field]: choice.value })).length)
}

export function isOffline(preview: Preview) {
  return preview.observation?.state === 'offline' || preview.error === 'not_live'
}

export function needsSourceAccess(error?: string) {
  return error === 'authentication_required' || error === 'configuration_required' || error === 'interaction_required'
}
