import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it } from 'vitest'
import type { ReplicaLeaseSummary } from '@/types/api'
import { ReplicaLeaseStatus } from './replica-lease-status'

const item: ReplicaLeaseSummary = {
  lease_id: 'lease-one', provider_node_id: 'provider', archive_id: 'archive', snapshot_id: 'snapshot',
  revision: '1', grant_hash: 'grant', owner_subject_id: 'subject', key_epoch: '1', reserved_bytes: '128',
  object_count: 4, completed_objects: 0, expires_at: '2026-12-21T00:00:00Z', status: 'offered',
}

it('updates replica progress and distinguishes proposed, renewing and reported deletion states', () => {
  const { rerender } = render(<ReplicaLeaseStatus leases={[item]} localNodeID="origin" />)
  expect(screen.getByText('외부 노드에 보관')).toBeVisible()
  expect(screen.getByText('제안된 만료 시각')).toBeVisible()
  rerender(<ReplicaLeaseStatus leases={[{ ...item, status: 'renewing', completed_objects: 4 }]} localNodeID="provider" />)
  expect(screen.getByText('이 노드에 보관')).toBeVisible()
  expect(screen.getByText('갱신 승인 대기')).toBeVisible()
  expect(screen.getByText('전송 완료 객체 4 / 4')).toBeVisible()
  expect(screen.getByText('계약 만료 시각').querySelector('time')).toHaveAttribute('datetime', item.expires_at)
  rerender(<ReplicaLeaseStatus leases={[{ ...item, status: 'deleted' }]} localNodeID="provider" />)
  expect(screen.getByText('제공 노드가 삭제를 보고함')).toBeVisible()
  expect(screen.queryByText('수락 대기')).not.toBeInTheDocument()
})

it('bounds the list and clamps the current page when leases disappear', () => {
  const leases = Array.from({ length: 6 }, (_, i) => ({ ...item, lease_id: String(i) }))
  const { rerender } = render(<ReplicaLeaseStatus leases={leases} localNodeID="origin" />)
  expect(screen.getAllByRole('listitem')).toHaveLength(5)
  fireEvent.click(screen.getByRole('button', { name: '다음 계약' }))
  expect(screen.getAllByRole('listitem')).toHaveLength(1)
  rerender(<ReplicaLeaseStatus leases={[item]} localNodeID="origin" />)
  expect(screen.getByText(/lease-one/)).toBeVisible()
  rerender(<ReplicaLeaseStatus leases={[]} localNodeID="origin" />)
  expect(screen.queryByRole('region')).not.toBeInTheDocument()
})
