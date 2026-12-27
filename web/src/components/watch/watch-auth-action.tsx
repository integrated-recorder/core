import { Link } from '@tanstack/react-router'
import { usePermissions } from '@/hooks/use-permissions'
import { useI18n } from '@/i18n/provider'

// Configuration is available only to users who can change source settings.
export function WatchAuthAction({ code, adapterId }: { code?: string; adapterId: string }) {
  const { can } = usePermissions()
  const { t } = useI18n()
  const label = code === 'authentication_required' ? t('watch.auth.login')
    : code === 'configuration_required' ? t(adapterId === 'chzzk' ? 'watch.auth.renew' : 'watch.error.configurationRequired')
      : code === 'interaction_required' ? t(adapterId === 'chzzk' ? 'watch.auth.age' : 'watch.error.interactionRequired') : undefined
  if (!label) return null
  return <div className="mt-2 space-y-1 text-xs">
    <p className="font-medium">{label}</p>
    {!(code === 'interaction_required' && adapterId === 'chzzk') && can('plugin.configure') &&
      <Link to="/sources/$adapterId" params={{ adapterId }} search={{ tab: 'configuration' }} className="font-medium text-primary hover:underline">{t('watch.auth.settings')}</Link>}
  </div>
}
