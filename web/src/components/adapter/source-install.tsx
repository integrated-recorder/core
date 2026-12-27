import { useContext } from 'react'
import { Link } from '@tanstack/react-router'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Download, RefreshCw } from 'lucide-react'
import { pluginsAPI } from '@/api'
import { pluginsQuery, qk } from '@/api/queries'
import { PluginTrustBadges } from '@/components/plugin-trust'
import { Button } from '@/components/ui/button'
import { usePermissions } from '@/hooks/use-permissions'
import { useI18n } from '@/i18n/provider'
import { DraftContext, publicDraft, type SourceDraft } from '@/lib/source-draft'
import type { SourceChoice } from '@/lib/source-links'

export function SourceInstall({ choice, destination, expectVersion }: {
  choice: SourceChoice; destination: SourceDraft['destination']; expectVersion: (version: string) => void
}) {
  const { can } = usePermissions()
  const { t } = useI18n()
  const { setDraft } = useContext(DraftContext)
  const client = useQueryClient()
  const manage = can('plugin.manage')
  const read = manage || can('plugin.read')
  const registry = useQuery({ ...pluginsQuery, enabled: read })
  const candidates = registry.data?.plugins?.filter(row => row.id === choice.adapterId && row.type === 'source')
  const plugin = candidates?.length === 1 ? candidates[0] : undefined
  const reload = async () => {
    await Promise.all([client.invalidateQueries({ queryKey: qk.adapters }), client.invalidateQueries({ queryKey: ['adapter'] })])
  }
  const refresh = useMutation({
    mutationFn: pluginsAPI.refresh, retry: false,
    onSuccess: updated => client.setQueryData(qk.plugins, updated),
  })
  const install = useMutation({
    mutationFn: async () => {
      const status = await pluginsAPI.install(choice.adapterId)
      const entry = status.plugins.find(item => item.id === choice.adapterId && item.type === 'source')
      if (!entry?.installed || !entry.installed_version) throw new Error('Activation not confirmed')
      return { status, version: entry.installed_version }
    }, retry: false, gcTime: 0,
    onSuccess: async ({ status, version }) => {
      expectVersion(version)
      client.setQueryData(qk.plugins, status)
      await reload()
    },
    onError: () => { void client.invalidateQueries({ queryKey: qk.plugins }) },
  })
  const pending = install.isPending || refresh.isPending
  return <div className="mt-2 space-y-2 text-sm">
    <p>{t(plugin?.installed ? 'quick.installPending' : 'link.missing', { name: choice.name })}</p>
    {read && registry.isPending ? <p role="status">{t('common.loading')}</p> : <>
      {plugin && <>
        <p className="flex flex-wrap items-center gap-2"><strong>{plugin.name}</strong> {plugin.available_version}
          <PluginTrustBadges trust={plugin.trust} warning />
        </p>
        {!plugin.installed && <p className="text-xs text-muted-foreground">{t('quick.reviewed')}</p>}
      </>}
      <div className="flex flex-wrap items-center gap-3">
        {!manage ? <p>{t('quick.missingPermission')}</p> : plugin?.installed ?
          <Button size="sm" type="button" variant="outline" onClick={() => void reload()} disabled={pending}>
            <RefreshCw className="h-4 w-4" aria-hidden />{t('quick.checkInstall')}
          </Button> : plugin?.available_version && registry.data?.state === 'ready' ?
          <Button size="sm" type="button" disabled={pending} onClick={() => install.mutate()}>
            <Download className="h-4 w-4" aria-hidden />{t(install.isPending ? 'common.loading' : 'quick.install', { name: plugin.name })}
          </Button> : registry.data?.state !== 'not_configured' &&
          <Button size="sm" type="button" variant="outline" disabled={pending} onClick={() => refresh.mutate()}>
            <RefreshCw className="h-4 w-4" aria-hidden />{t('quick.registryRetry')}
          </Button>}
        {read && <Link to="/plugins" className="font-medium text-primary hover:underline"
          onClick={() => setDraft(publicDraft(destination, choice.adapterId, choice.value))}>{t('link.registry')}</Link>}
      </div>
      {registry.data?.state === 'not_configured' && <p role="status">{t('plugins.registry.notConfigured')}</p>}
      {(refresh.isError || registry.isError || refresh.data?.state === 'unavailable') && <p role="alert">{t('plugins.registry.unavailable')}</p>}
      {install.isError && <p role="alert">{t('plugins.installFailed')}</p>}
    </>}
  </div>
}
