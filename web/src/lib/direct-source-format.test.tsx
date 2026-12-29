import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { SchemaForm } from '@/components/schema-form'
import { translate } from '@/i18n/catalog'
import type { AdapterDescriptor, Schema } from '@/types/api'
import { archiveOnlySourceFormat, directSourceFormatLabel, isDirectStreamDescriptor, localizeDirectSourceSchema } from './direct-source-format'

const schema: Schema = { fields: [
  { key: 'manifest_url', control: 'text', label: 'Source URL', required: true },
  { key: 'format', control: 'select', label: 'Source format', default: 'hls', options: [
    { value: 'hls', label: 'HLS manifest' }, { value: 'stream', label: 'Byte stream' },
    { value: 'mpegts', label: 'MPEG-TS' }, { value: 'packet_stream', label: 'Packets' },
  ] },
] }

describe('direct source format', () => {
  it('preserves legacy and unrelated schemas and localizes bundled choices', () => {
    const legacy = { fields: schema.fields.slice(0, 1) }
    const t = (key: Parameters<typeof translate>[1]) => translate('ko-KR', key)
    expect(localizeDirectSourceSchema(legacy, 'hls', t)).toEqual(legacy)
    expect(localizeDirectSourceSchema(schema, 'other', t)).toBe(schema)
    const localized = localizeDirectSourceSchema(schema, 'hls', t)!
    expect(localized.fields[0].label).toBe('소스 URL')
    expect(localizeDirectSourceSchema(legacy, 'hls', t)?.fields[0].label).toBe('Source URL')
    expect(localized.fields[1].options?.map(option => option.label)).toEqual([
      'HLS 매니페스트', '연속 바이트 스트림', '연속 MPEG-TS', '길이 접두사 패킷 스트림',
    ])
  })

  it('submits the selected format after the URL, with HLS as the default', async () => {
    const submit = vi.fn()
    render(<SchemaForm schema={schema} onSubmit={submit} submitLabel="Submit" />)
    const format = screen.getByLabelText('Source format')
    expect(format).toHaveValue(JSON.stringify('hls'))
    fireEvent.change(screen.getByLabelText(/Source URL/), { target: { value: 'https://example.test/live' } })
    fireEvent.change(format, { target: { value: JSON.stringify('packet_stream') } })
    fireEvent.click(screen.getByRole('button', { name: 'Submit' }))
    await waitFor(() => expect(submit).toHaveBeenCalledWith(expect.objectContaining({
      values: { manifest_url: 'https://example.test/live', format: 'packet_stream' },
    })))
  })

  it('disables media previews only for archive-only source formats', () => {
    expect(['hls', 'stream', 'mpegts', 'packet_stream'].map(archiveOnlySourceFormat)).toEqual([false, true, false, true])
  })

  it('recognizes only the bundled direct-stream descriptor and labels the selected format', () => {
    const descriptor: AdapterDescriptor = {
      id: 'hls', name: 'HLS', version: '1', protocol_version: 1,
      input_schema: schema, configuration_schema: { fields: [] }, media_types: ['hls', 'stream'],
    }
    expect(isDirectStreamDescriptor(descriptor)).toBe(true)
    expect(isDirectStreamDescriptor({ ...descriptor, media_types: ['hls'] })).toBe(false)
    expect(isDirectStreamDescriptor({ ...descriptor, id: 'other' })).toBe(false)
    const t = (key: Parameters<typeof translate>[1]) => translate('en-US', key)
    expect(directSourceFormatLabel('stream', t)).toBe('Continuous byte stream')
    expect(directSourceFormatLabel('unknown', t)).toBeUndefined()
  })
})
