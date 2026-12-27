import { useI18n } from '@/i18n/provider'
import { formatBytes } from '@/lib/utils'

type Props = {
  known?: boolean
  total: number
  used: number
  available: number
  daily?: boolean
}

export function FilesystemCapacity({ known, total, used, available, daily }: Props) {
  const { t } = useI18n()
  if (known === false || !Number.isFinite(total) || total <= 0) {
    return <p className="text-sm text-muted-foreground">{t('storage.pool.filesystemCapacity')}: {t('setup.storage.capacityUnknown')}</p>
  }
  if (daily) return <section aria-label={t('settings.diskUsed')} className="space-y-3">
    <dl className="grid grid-cols-2 gap-3 text-sm">
      <div><dt className="text-xs text-muted-foreground">{t('settings.diskUsed')}</dt><dd className="mt-1 font-semibold tabular-nums">{formatBytes(used)}</dd></div>
      <div><dt className="text-xs text-muted-foreground">{t('settings.diskAvailable')}</dt><dd className="mt-1 font-semibold tabular-nums">{formatBytes(available)}</dd></div>
    </dl>
    <progress className="storage-progress" value={used} max={total} aria-label={t('settings.diskUsed')} />
  </section>
  return <section aria-label={t('storage.pool.filesystemCapacity')}>
    <p className="text-xs font-medium text-muted-foreground">{t('storage.pool.filesystemCapacity')}</p>
    <progress className="storage-progress mt-2" value={used} max={total} aria-label={t('settings.filesystemUsed')} />
    <dl className="mt-3 grid grid-cols-3 gap-3 text-xs">
      {[[t('settings.filesystemTotal'), total], [t('settings.filesystemUsed'), used], [t('settings.availableSpace'), available]].map(([label, bytes]) => <div key={label}><dt className="text-muted-foreground">{label}</dt><dd className="mt-1 font-medium tabular-nums">{formatBytes(bytes as number)}</dd></div>)}
    </dl>
  </section>
}
