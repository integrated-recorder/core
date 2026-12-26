import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { SourceSettings } from './source-settings'
import type { Adapter, AdapterConfig, SchemaField } from '@/types/api'

const mocks = vi.hoisted(() => ({ saveConfig: vi.fn(), toast: vi.fn() }))
vi.mock('@/api', async importOriginal => {
  const actual = await importOriginal<typeof import('@/api')>()
  return { ...actual, adaptersAPI: { ...actual.adaptersAPI, saveConfig: mocks.saveConfig } }
})
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast: mocks.toast }) }))
vi.mock('@/hooks/use-source-preview', () => ({ useSourcePreview: () => ({ state: 'idle' }) }))
vi.mock('./source-link', () => ({ SourceObservationPanel: () => null }))
vi.mock('@tanstack/react-router', async importOriginal => ({ ...await importOriginal<typeof import('@tanstack/react-router')>(), Link: ({ children, to, ...props }: React.AnchorHTMLAttributes<HTMLAnchorElement> & { to?: string }) => <a {...props} href={to}>{children}</a> }))

const adapter = (version = '2.4.1'): Adapter => ({
  status: { id: 'chzzk', name: 'CHZZK', state: 'ready', version },
  descriptor: { id: 'chzzk', name: 'CHZZK', version, protocol_version: 1, input_schema: { fields: [] }, configuration_schema: { fields: [] }, media_types: [] },
})
const fields = [
  { key: 'NID_AUT', control: 'secret' as const, label: 'NID_AUT' },
  { key: 'NID_SES', control: 'secret' as const, label: 'NID_SES' },
]
const config = (configured: string[] = []): AdapterConfig => {
  const secrets = Object.fromEntries(configured.map(key => [key, { configured: true }]))
  return {
    schema: { fields }, values: {}, secrets, stored: { values: {}, secrets }, effective: { values: {}, secrets },
    value_sources: {}, secret_sources: {}, current_scope: 'plugin',
  }
}
function renderSettings(options: { version?: string; configured?: string[]; resource?: { resource_type: string; resource_id: string }; canManage?: boolean; fields?: SchemaField[] } = {}) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const currentConfig = config(options.configured)
  if (options.fields) currentConfig.schema.fields = options.fields
  return render(<QueryClientProvider client={client}><SourceSettings adapter={adapter(options.version)} config={currentConfig} resource={options.resource} canManage={options.canManage ?? true} /></QueryClientProvider>)
}

beforeEach(() => {
  vi.clearAllMocks()
  mocks.saveConfig.mockResolvedValue(config(['NID_AUT', 'NID_SES']))
})

describe('SourceSettings CHZZK account settings', () => {
  it('rejects an incomplete pair locally and never sends a partial credential', async () => {
    renderSettings()
    expect(screen.getByText('현재 소스 버전 2.4.1')).toBeInTheDocument()
    expect(screen.getByText(/세션 값은 HTTPS 또는 이 기기의 로컬 연결에서만 입력하세요/)).toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('NID_AUT'), { target: { value: 'x' } })
    fireEvent.click(screen.getByRole('button', { name: '설정 저장' }))
    await waitFor(() => expect(mocks.toast).toHaveBeenCalledWith('설정 저장 실패', '네이버 세션 값은 두 개 모두 등록하거나 모두 지워야 합니다.', 'error'))
    expect(mocks.saveConfig).not.toHaveBeenCalled()
    expect(document.body).not.toHaveTextContent('x')
  })

  it('allows replacing one secret while retaining its configured partner without exposing it in UI', async () => {
    renderSettings({ configured: ['NID_AUT', 'NID_SES'] })
    fireEvent.change(screen.getByLabelText('NID_AUT'), { target: { value: 'y' } })
    fireEvent.click(screen.getByRole('button', { name: '설정 저장' }))
    await waitFor(() => expect(mocks.saveConfig).toHaveBeenCalledWith('chzzk', expect.objectContaining({ secrets: { NID_AUT: 'y' }, clear_secrets: [] })))
    expect(document.body).not.toHaveTextContent('y')
    expect(mocks.toast).toHaveBeenCalledWith('설정을 저장했습니다.')
  })

  it('allows removing both stored secrets together', async () => {
    renderSettings({ configured: ['NID_AUT', 'NID_SES'] })
    const clearButtons = screen.getAllByRole('button', { name: '명시적으로 삭제' })
    fireEvent.click(clearButtons[0]!)
    fireEvent.click(clearButtons[1]!)
    fireEvent.click(screen.getByRole('button', { name: '설정 저장' }))
    await waitFor(() => expect(mocks.saveConfig).toHaveBeenCalledWith('chzzk', expect.objectContaining({ secrets: {}, clear_secrets: ['NID_AUT', 'NID_SES'] })))
  })

  it('explains unsupported older plugin versions and links managers to plugin updates', () => {
    renderSettings({ version: '1.3.0', fields: [{ key: 'legacy_option', control: 'text', label: 'Legacy option' }], canManage: true })
    expect(screen.getByText('현재 소스 버전 1.3.0')).toBeInTheDocument()
    expect(screen.getByText(/현재 치지직 플러그인은 네이버 세션 설정을 제공하지 않습니다/)).toBeInTheDocument()
    expect(screen.getByRole('link', { name: '플러그인 목록 보기' })).toHaveAttribute('href', '/plugins')
    expect(screen.queryByLabelText('NID_AUT')).not.toBeInTheDocument()
  })

  it('keeps the unsupported-version guidance available without a management link for viewers', () => {
    renderSettings({ version: '1.3.0', fields: [{ key: 'legacy_option', control: 'text', label: 'Legacy option' }], canManage: false })
    expect(screen.getByText(/플러그인을 업데이트한 뒤 이 화면에서 버전을 다시 확인하세요/)).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: '플러그인 목록 보기' })).not.toBeInTheDocument()
  })

  it('keeps resource-scoped settings separate from plugin-wide Naver sessions', () => {
    renderSettings({ fields: [{ key: 'channel_option', control: 'text', label: 'Channel option' }], resource: { resource_type: 'channel', resource_id: 'fixture' } })
    expect(screen.queryByText(/현재 소스 버전/)).not.toBeInTheDocument()
    expect(screen.queryByText(/네이버 세션 설정을 제공하지 않습니다/)).not.toBeInTheDocument()
    expect(screen.queryByLabelText('NID_AUT')).not.toBeInTheDocument()
    expect(screen.getByLabelText('Channel option')).toBeInTheDocument()
  })
})
