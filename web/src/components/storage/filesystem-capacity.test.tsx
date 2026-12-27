import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { FilesystemCapacity } from './filesystem-capacity'

describe('filesystem capacity', () => {
  it('shows reported filesystem values and uses reported usage for progress', () => {
    render(<FilesystemCapacity known total={1024} used={512} available={400} />)
    expect(screen.getByText('1.00 KB')).toBeInTheDocument()
    expect(screen.getByText('512 B')).toBeInTheDocument()
    expect(screen.getByText('400 B')).toBeInTheDocument()
    expect(screen.getByRole('progressbar')).toHaveAttribute('value', '512')
  })

  it('shows daily disk usage and free space as distinct values', () => {
    render(<FilesystemCapacity daily known total={1024} used={512} available={400} />)
    expect(screen.getByText('디스크 전체 사용')).toBeInTheDocument()
    expect(screen.getByText('남은 공간')).toBeInTheDocument()
    expect(screen.getByText('512 B')).toBeInTheDocument()
    expect(screen.getByText('400 B')).toBeInTheDocument()
    expect(screen.getByRole('progressbar')).toHaveAttribute('max', '1024')
  })

  it('does not show zero capacity or progress when unavailable', () => {
    render(<FilesystemCapacity known={false} total={0} used={0} available={0} />)
    expect(screen.getByText(/용량 알 수 없음/)).toBeInTheDocument()
    expect(screen.queryByRole('progressbar')).not.toBeInTheDocument()
    expect(screen.queryByText('0 B')).not.toBeInTheDocument()
  })
})
