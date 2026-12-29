import type { TranslationKey, TranslationValues } from '@/i18n/catalog'
import type { AdapterDescriptor, Schema } from '@/types/api'

const formatLabels: Record<string, TranslationKey> = {
  hls: 'sourceFormat.hls',
  stream: 'sourceFormat.stream',
  mpegts: 'sourceFormat.mpegts',
  packet_stream: 'sourceFormat.packets',
}

export function archiveOnlySourceFormat(format: unknown) {
  return format === 'stream' || format === 'packet_stream'
}

export function isDirectStreamDescriptor(descriptor?: AdapterDescriptor) {
  return descriptor?.id === 'hls' && descriptor.media_types?.includes('stream') === true
}

export function directSourceFormatLabel(format: unknown, t: (key: TranslationKey, values?: TranslationValues) => string) {
  return typeof format === 'string' && Object.prototype.hasOwnProperty.call(formatLabels, format)
    ? t(formatLabels[format]) : undefined
}

// Keep legacy descriptors and all other adapters' schema labels untouched.
export function localizeDirectSourceSchema(schema: Schema | undefined, adapterId: string, t: (key: TranslationKey, values?: TranslationValues) => string): Schema | undefined {
  if (!schema || adapterId !== 'hls') return schema
  const direct = schema.fields.some(field => field.key === 'format' && field.control === 'select' && field.options?.some(option => option.value === 'stream'))
  return { ...schema, fields: schema.fields.map(field => field.key === 'format' && field.control === 'select'
    ? { ...field, label: t('sourceFormat.label'), options: field.options?.map(option => ({
      ...option, label: directSourceFormatLabel(option.value, t) ?? option.label,
    })) } : direct && field.key === 'manifest_url' && field.control === 'text'
      ? { ...field, label: t('sourceFormat.url') } : field) }
}
