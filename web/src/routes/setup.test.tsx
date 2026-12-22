import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import * as ts from 'typescript'
import { I18nProvider } from '@/i18n/provider'
import { SetupPage } from './setup'

const mocks = vi.hoisted(() => ({
  status: vi.fn(), session: vi.fn(), bootstrap: vi.fn(), login: vi.fn(), begin: vi.fn(), storageTest: vi.fn(), complete: vi.fn(),
  info: vi.fn(), adapters: vi.fn(), navigate: vi.fn(),
}))
vi.mock('@/api', async importOriginal => {
  const actual = await importOriginal<typeof import('@/api')>()
  return {
    ...actual,
    authAPI: { ...actual.authAPI, session: mocks.session, bootstrap: mocks.bootstrap, login: mocks.login },
    setupAPI: { status: mocks.status, begin: mocks.begin, storageTest: mocks.storageTest, complete: mocks.complete },
    dashboardAPI: { ...actual.dashboardAPI, info: mocks.info },
    adaptersAPI: { ...actual.adaptersAPI, list: mocks.adapters },
  }
})
vi.mock('@tanstack/react-router', async importOriginal => ({ ...await importOriginal<typeof import('@tanstack/react-router')>(), useNavigate: () => mocks.navigate }))

const status = (state: 'uninitialized' | 'setup_in_progress' | 'ready' | 'recovery_required', overrides: Record<string, unknown> = {}) => ({
  state, administrator_configured: state !== 'uninitialized', recovery_required: state === 'recovery_required',
  auth_disabled: false, version: '1.2.3', release_channel: 'stable', ...overrides,
})
const session = (authenticated: boolean) => ({ auth_enabled: true, authenticated, needs_bootstrap: !authenticated, csrf_token: authenticated ? 'session-csrf' : 'initial-csrf' })
const adapterReady = [{ status: { id: 'owncast', name: 'Owncast', state: 'running' }, descriptor: { id: 'owncast', name: 'Owncast' } }]
const storagePassed = { status: 'ready' as const, capacity_known: true, free_bytes: 4_000_000_000, write_test: 'passed' as const, durability_test: 'passed' as const }
const storageCapacityUnknown = { status: 'warning' as const, capacity_known: false, write_test: 'passed' as const, durability_test: 'passed' as const }

function renderSetup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  return render(<QueryClientProvider client={client}><I18nProvider><SetupPage /></I18nProvider></QueryClientProvider>)
}

function setBrowserLocale(locale: string) {
  Object.defineProperty(navigator, 'languages', { configurable: true, value: [locale] })
  Object.defineProperty(navigator, 'language', { configurable: true, value: locale })
}

function setNativeInputValue(input: HTMLInputElement, value: string) {
  const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')?.set
  if (!setter) throw new Error('native input value setter is unavailable')
  setter.call(input, value)
}

beforeEach(() => {
  setBrowserLocale('ko-KR')
  vi.clearAllMocks()
  mocks.status.mockResolvedValue(status('uninitialized'))
  mocks.session.mockResolvedValue(session(false))
  mocks.bootstrap.mockResolvedValue(session(true))
  mocks.login.mockResolvedValue(session(true))
  mocks.begin.mockResolvedValue(status('setup_in_progress'))
  mocks.storageTest.mockResolvedValue(storagePassed)
  mocks.complete.mockResolvedValue(status('ready'))
  mocks.info.mockResolvedValue({ version: '1.2.3' })
  mocks.adapters.mockResolvedValue(adapterReady)
})

describe('first-run setup flow', () => {
  it('resolves unauthenticated setup to en-US from browser locale', async () => {
    setBrowserLocale('en-US')
    renderSetup()
    expect(await screen.findByRole('heading', { name: 'Get started with Integrated Recorder' })).toBeInTheDocument()
    expect(screen.queryByText('Complete a few setup steps to get started.')).not.toBeInTheDocument()
    await waitFor(() => expect(document.documentElement.lang).toBe('en-US'))
    expect(document.body.textContent).not.toMatch(/[\uac00-\ud7a3]/)
  })

  it('resolves unauthenticated setup to ko-KR from browser locale', async () => {
    renderSetup()
    expect(await screen.findByRole('heading', { name: 'Integrated Recorder 시작하기' })).toBeInTheDocument()
    expect(screen.queryByText('처음 몇 가지만 설정하면 바로 시작할 수 있습니다.')).not.toBeInTheDocument()
    await waitFor(() => expect(document.documentElement.lang).toBe('ko-KR'))
  })

  it('renders the setup progress as an accessible horizontal stepper above the form', async () => {
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '시작하기' }))

    const navigation = screen.getByRole('navigation', { name: '설치 단계' })
    const steps = Array.from(navigation.querySelectorAll('li'))
    expect(steps).toHaveLength(5)
    expect(steps.map(step => step.querySelector('[data-step-indicator] > span:last-child')?.textContent)).toEqual(['시작', '관리자', '저장소', '어댑터', '완료 확인'])
    expect(steps[0]).toHaveAttribute('data-step-state', 'complete')
    expect(steps[1]).toHaveAttribute('aria-current', 'step')
    expect(steps[1]).toHaveAttribute('data-step-state', 'current')
    expect(steps[4]).toHaveAttribute('data-step-state', 'upcoming')
    expect(navigation.querySelectorAll('[data-step-connector="true"]')).toHaveLength(4)
    expect(navigation.querySelector('ol')).toHaveClass('flex')

    const form = screen.getByLabelText('계정').closest('form')!
    expect(navigation.compareDocumentPosition(form) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(form).toHaveClass('w-full', 'max-w-3xl')
  })

  it('keeps setup UI text in translation keys', () => {
    const source = readFileSync(resolve(process.cwd(), 'src/routes/setup.tsx'), 'utf8')
    const file = ts.createSourceFile('setup.tsx', source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX)
    const visibleLiterals: string[] = []
    const visit = (node: ts.Node) => {
      if (ts.isJsxText(node) && /[\p{L}\p{N}]/u.test(node.getText(file))) visibleLiterals.push(node.getText(file).trim())
      ts.forEachChild(node, visit)
    }
    visit(file)
    expect(visibleLiterals).toEqual([])
  })

  it('lets the user choose the first Owner login and bootstraps from native form values without a setup code', async () => {
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '시작하기' }))
    const username = screen.getByLabelText('계정') as HTMLInputElement
    const password = screen.getByLabelText('관리자 비밀번호') as HTMLInputElement
    const confirmation = screen.getByLabelText('비밀번호 확인') as HTMLInputElement
    expect(username).toHaveAttribute('type', 'text')
    expect(username).toHaveAttribute('name', 'username')
    expect(username).toHaveValue('')
    expect(username).toHaveAttribute('autocomplete', 'username')
    expect(username).not.toHaveAttribute('readonly')
    expect(username).not.toBeDisabled()
    expect(username).not.toHaveAttribute('type', 'hidden')
    expect(password).toHaveAttribute('name', 'password')
    expect(password).toHaveAttribute('autocomplete', 'new-password')
    expect(confirmation).toHaveAttribute('name', 'password_confirmation')
    expect(confirmation).toHaveAttribute('autocomplete', 'new-password')
    expect(username).toHaveAttribute('id', 'setup-username')
    expect(password).toHaveAttribute('id', 'setup-password')
    expect(confirmation).toHaveAttribute('id', 'setup-password-confirm')
    expect(username.labels?.[0]).toHaveAttribute('for', 'setup-username')
    expect(password.labels?.[0]).toHaveAttribute('for', 'setup-password')
    expect(confirmation.labels?.[0]).toHaveAttribute('for', 'setup-password-confirm')
    expect(username.compareDocumentPosition(password) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    const form = username.closest('form')!
    expect(form).toHaveAttribute('id', 'owner-bootstrap-form')
    expect(form).toHaveAttribute('name', 'owner-bootstrap')
    expect(form).toHaveAttribute('method', 'post')
    expect(form).toHaveAttribute('autocomplete', 'on')
    expect(password.closest('form')).toBe(form)
    expect(form).toContainElement(screen.getByRole('button', { name: '관리자 계정 만들기' }))
    expect(password).not.toHaveAttribute('minlength')
    expect(password).not.toHaveAttribute('maxlength')
    expect(password).not.toHaveAttribute('passwordrules')

    setNativeInputValue(username, 'sangwook')
    // Mirrors a currently documented Apple generated password: printable ASCII,
    // 20 characters, and within the server's 12–72 UTF-8 byte contract.
    const generatedPassword = 'A7bc-defghijk-lmnopq'
    setNativeInputValue(password, generatedPassword)
    setNativeInputValue(confirmation, generatedPassword)
    expect(new FormData(form).get('username')).toBe('sangwook')
    expect(new FormData(form).get('password')).toBe(generatedPassword)
    expect(new FormData(form).get('password_confirmation')).toBe(generatedPassword)
    fireEvent.submit(form)
    await waitFor(() => expect(mocks.bootstrap).toHaveBeenCalledWith('sangwook', generatedPassword))
    await waitFor(() => expect(mocks.begin).toHaveBeenCalledTimes(1))
    expect(await screen.findByRole('heading', { name: '저장소 확인' })).toBeInTheDocument()
  })

  it('keeps native AutoFill values mounted until the bootstrap and setup transition succeeds', async () => {
    let finishBegin: (() => void) | undefined
    mocks.begin.mockReturnValueOnce(new Promise(resolve => { finishBegin = () => resolve(status('setup_in_progress')) }))
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '시작하기' }))
    const username = screen.getByLabelText('계정') as HTMLInputElement
    const password = screen.getByLabelText('관리자 비밀번호') as HTMLInputElement
    const confirmation = screen.getByLabelText('비밀번호 확인') as HTMLInputElement
    const form = username.closest('form')!
    setNativeInputValue(username, 'autofill-owner')
    setNativeInputValue(password, 'A7bc-defghijk-lmnopq')
    setNativeInputValue(confirmation, 'A7bc-defghijk-lmnopq')

    fireEvent.submit(form)
    await waitFor(() => expect(mocks.begin).toHaveBeenCalledTimes(1))
    expect(form.isConnected).toBe(true)
    expect(username).toHaveValue('autofill-owner')
    expect(password).toHaveValue('A7bc-defghijk-lmnopq')
    expect(confirmation).toHaveValue('A7bc-defghijk-lmnopq')

    finishBegin?.()
    expect(await screen.findByRole('heading', { name: '저장소 확인' })).toBeInTheDocument()
    expect(form.isConnected).toBe(false)
  })

  it('rejects password mismatch before submitting the bootstrap request', async () => {
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '시작하기' }))
    fireEvent.change(screen.getByLabelText('계정'), { target: { value: 'setup-user' } })
    fireEvent.change(screen.getByLabelText('관리자 비밀번호'), { target: { value: 'a-strong-passphrase' } })
    fireEvent.change(screen.getByLabelText('비밀번호 확인'), { target: { value: 'different-passphrase' } })
    fireEvent.click(screen.getByRole('button', { name: '관리자 계정 만들기' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('비밀번호 확인이 일치하지 않습니다.')
    expect(mocks.bootstrap).not.toHaveBeenCalled()
  })

  it('shows a bootstrap error without leaving setup or exposing a filesystem path', async () => {
    mocks.bootstrap.mockRejectedValueOnce(new Error('Bootstrap was rejected'))
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '시작하기' }))
    fireEvent.change(screen.getByLabelText('계정'), { target: { value: 'setup-user' } })
    fireEvent.change(screen.getByLabelText('관리자 비밀번호'), { target: { value: 'a-strong-passphrase' } })
    fireEvent.change(screen.getByLabelText('비밀번호 확인'), { target: { value: 'a-strong-passphrase' } })
    fireEvent.click(screen.getByRole('button', { name: '관리자 계정 만들기' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('계정을 만들지 못했습니다.')
    expect(screen.queryByText('Bootstrap was rejected')).not.toBeInTheDocument()
    expect(document.body.textContent).not.toContain('/data/')
    expect(mocks.begin).not.toHaveBeenCalled()
  })

  it('resumes an authenticated setup_in_progress installation at storage diagnostics', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(true))
    renderSetup()
    expect(await screen.findByRole('heading', { name: '저장소 확인' })).toBeInTheDocument()
    expect(screen.queryByLabelText('설치 코드')).not.toBeInTheDocument()
    expect(mocks.bootstrap).not.toHaveBeenCalled()
  })

  it('accepts the selected username in setup resume and submits native current credentials', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(false))
    renderSetup()
    const username = await screen.findByLabelText('계정') as HTMLInputElement
    const password = screen.getByLabelText('관리자 비밀번호') as HTMLInputElement
    expect(username).toHaveAttribute('type', 'text')
    expect(username).toHaveAttribute('name', 'username')
    expect(username).toHaveValue('')
    expect(username).toHaveAttribute('autocomplete', 'username')
    expect(username).not.toHaveAttribute('readonly')
    expect(username).not.toBeDisabled()
    expect(password).toHaveAttribute('type', 'password')
    expect(password).toHaveAttribute('name', 'password')
    expect(password).toHaveAttribute('autocomplete', 'current-password')
    setNativeInputValue(username, 'sangwook')
    setNativeInputValue(password, 'owner-current-password')
    fireEvent.submit(username.closest('form')!)
    await waitFor(() => expect(mocks.login).toHaveBeenCalledWith('sangwook', 'owner-current-password'))
  })

  it('lets the user retry a failed storage test', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(true))
    mocks.storageTest.mockRejectedValueOnce(new Error('storage probe unavailable')).mockResolvedValueOnce(storagePassed)
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '저장소 검사 실행' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('저장소 검사를 완료하지 못했습니다. 저장소 설정을 확인한 뒤 다시 시도하세요.')
    fireEvent.click(screen.getByRole('button', { name: '저장소 검사 실행' }))
    expect(await screen.findByText('기본 저장소 진단')).toBeInTheDocument()
    expect(screen.getAllByText('정상').length).toBeGreaterThan(0)
  })

  it('shows reported total, used and available filesystem capacity during setup', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(true))
    mocks.storageTest.mockResolvedValue({ ...storagePassed, total_bytes: 1024, used_bytes: 512, free_bytes: 400 })
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '저장소 검사 실행' }))
    expect(await screen.findByText('1.00 KB')).toBeInTheDocument()
    expect(screen.getByText('512 B')).toBeInTheDocument()
    expect(screen.getByText('400 B')).toBeInTheDocument()
  })

  it('shows unknown provider capacity as a warning and still permits setup completion', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(true))
    mocks.storageTest.mockResolvedValue(storageCapacityUnknown)
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '저장소 검사 실행' }))
    await waitFor(() => expect(mocks.storageTest).toHaveBeenCalledTimes(1))
    expect(await screen.findByText(/저장소가 사용 가능 용량을 제공하지 않아 용량은 알 수 없습니다/)).toBeInTheDocument()
    expect(screen.getAllByText('용량 알 수 없음').length).toBeGreaterThan(0)
    fireEvent.click(screen.getByRole('button', { name: '계속' }))
    fireEvent.click(await screen.findByRole('button', { name: '계속' }))
    fireEvent.click(await screen.findByRole('button', { name: '설치 완료' }))
    await waitFor(() => expect(mocks.complete).toHaveBeenCalledTimes(1))
  })

  it('shows adapter warnings while allowing installation to continue', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(true))
    mocks.adapters.mockResolvedValue([{ status: { id: 'owncast', name: 'Owncast', state: 'failed' } }])
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '저장소 검사 실행' }))
    expect(await screen.findByText('기본 저장소 진단')).toBeInTheDocument()
    fireEvent.click(await screen.findByRole('button', { name: '계속' }))
    expect(await screen.findByText(/일부 어댑터에 설정이나 확인이 필요합니다/)).toBeInTheDocument()
    expect(screen.getByText('Owncast')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '계속' })).toBeEnabled()
  })

  it('completes installation and opens the dashboard without restarting', async () => {
    mocks.status.mockResolvedValue(status('setup_in_progress'))
    mocks.session.mockResolvedValue(session(true))
    renderSetup()
    fireEvent.click(await screen.findByRole('button', { name: '저장소 검사 실행' }))
    expect(await screen.findByText('기본 저장소 진단')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '계속' }))
    fireEvent.click(await screen.findByRole('button', { name: '계속' }))
    fireEvent.click(await screen.findByRole('button', { name: '설치 완료' }))
    expect(await screen.findByRole('heading', { name: 'Integrated Recorder가 준비되었습니다' })).toBeInTheDocument()
    expect(mocks.complete).toHaveBeenCalledTimes(1)
    fireEvent.click(screen.getByRole('button', { name: 'Recorder 열기' }))
    expect(mocks.navigate).toHaveBeenCalledWith({ to: '/' })
  })

  it('shows a fail-closed recovery screen with only a safe diagnostic code', async () => {
    mocks.status.mockResolvedValue(status('recovery_required', { diagnostic_code: 'INSTALLATION_STATE_INVALID' }))
    renderSetup()
    expect(await screen.findByRole('heading', { name: '설치 상태를 확인할 수 없습니다' })).toBeInTheDocument()
    expect(screen.getByText('INSTALLATION_STATE_INVALID')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /초기화|reset/i })).not.toBeInTheDocument()
    expect(mocks.complete).not.toHaveBeenCalled()
  })
})
