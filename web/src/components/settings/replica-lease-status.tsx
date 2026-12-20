import { useState } from 'react'
import { Button } from '@/components/ui/button'
import type { TranslationKey } from '@/i18n/catalog'
import { useI18n } from '@/i18n/provider'
import type { ReplicaLeaseSummary } from '@/types/api'

const pageSize = 5
const statuses = new Map<string, TranslationKey>([
  ['offered', 'identity.leaseOffered'],
  ['accepted', 'identity.leaseAccepted'],
  ['transferring', 'identity.leaseTransferring'],
  ['verifying', 'identity.leaseVerifying'],
  ['active', 'identity.leaseActive'],
  ['renewing', 'identity.leaseRenewing'],
  ['expired', 'identity.leaseExpired'],
  ['failed', 'identity.leaseFailed'],
  ['terminating', 'identity.leaseTerminating'],
  ['deleted', 'identity.leaseDeleted'],
  ['unconfirmed', 'identity.leaseUnconfirmed'],
])

export function ReplicaLeaseStatus({ leases, localNodeID }: { leases: ReplicaLeaseSummary[]; localNodeID: string }) {
  const { t, locale } = useI18n()
  const [selected, setSelected] = useState(0)
  if (!leases.length) return null
  const last = Math.ceil(leases.length / pageSize) - 1
  const page = Math.min(last, selected)
  return (
    <section className="space-y-2 rounded-md border border-border p-3" aria-label={t('identity.leaseTitle')}>
      <h3 className="text-sm font-medium">{t('identity.leaseTitle')}</h3>
      <ul className="divide-y divide-border text-xs">
        {leases.slice(page * pageSize, (page + 1) * pageSize).map(item => {
          const expires = Date.parse(item.expires_at)
          const offered = item.status === 'offered'
          return (
            <li key={item.lease_id} className="space-y-1 py-2">
              <div className="flex flex-wrap justify-between gap-1 font-medium">
                <span>{t(item.provider_node_id === localNodeID ? 'identity.leaseInbound' : 'identity.leaseOutbound')}</span>
                <span>{t(statuses.get(item.status) ?? 'identity.leaseUnknown')}</span>
              </div>
              <p className="break-all font-mono">{item.archive_id} · {item.snapshot_id}</p>
              <p>{t('identity.leaseProgress', { done: item.completed_objects, total: item.object_count })}</p>
              {Number.isFinite(expires) && <p>{t(offered ? 'identity.leaseProposed' : 'identity.leaseCommitted')} <time dateTime={item.expires_at}>{new Date(expires).toLocaleString(locale)}</time></p>}
              <p className="break-all font-mono text-muted-foreground">{item.lease_id} → {item.provider_node_id}</p>
            </li>
          )
        })}
      </ul>
      {last > 0 && <div className="flex items-center justify-between">
        <Button type="button" size="sm" variant="outline" disabled={!page} onClick={() => setSelected(page - 1)}>{t('identity.leasePrevious')}</Button>
        <span className="text-xs">{page + 1} / {last + 1}</span>
        <Button type="button" size="sm" variant="outline" disabled={page === last} onClick={() => setSelected(page + 1)}>{t('identity.leaseNext')}</Button>
      </div>}
    </section>
  )
}
