import { useState } from 'react'
import { ExternalLink, ShieldCheck } from 'lucide-react'
import { useQueryClient } from '@tanstack/react-query'
import { Link } from '@tanstack/react-router'
import { adaptersAPI } from '@/api'
import { qk } from '@/api/queries'
import { Input } from '@/components/ui/input'
import { SchemaForm } from '@/components/schema-form'
import { useToast } from '@/components/ui/use-toast'
import { useI18n } from '@/i18n/provider'
import { useSourcePreview } from '@/hooks/use-source-preview'
import { previewChannel } from '@/lib/source-links'
import type { Adapter, AdapterConfig, ResourceRef } from '@/types/api'
import { SourceObservationPanel } from './source-link'

const sessionFields = ['NID_AUT', 'NID_SES']

function NaverAccess({ adapter, config }: { adapter: Adapter; config: AdapterConfig }) {
  const { t } = useI18n()
  const [value, setValue] = useState('')
  const preview = useSourcePreview(adapter, value, true)
  const count = sessionFields.filter(key => config.effective.secrets[key]?.configured).length
  return <section className="mb-5 rounded-md border border-border bg-muted/20 p-3.5">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h3 className="flex items-center gap-2 text-sm font-semibold"><ShieldCheck className="h-4 w-4 text-primary" aria-hidden />{t('link.account')}</h3>
      <a className="inline-flex items-center gap-1 text-sm font-medium text-primary hover:underline" href="https://chzzk.naver.com/" target="_blank" rel="noreferrer noopener">{t('link.login')}<ExternalLink className="h-3.5 w-3.5" aria-hidden /></a>
    </div>
    <p className="mt-2 text-sm">{t(count === 2 ? 'link.saved' : count === 1 ? 'link.incomplete' : 'link.anonymous')}</p>
    <p className="mt-1 text-xs leading-5 text-muted-foreground">{t('link.renew')}</p>
    {!window.isSecureContext && <p className="mt-2 text-xs font-medium text-destructive">{t('link.https')}</p>}
    {count === 2 && <><label className="mt-4 block space-y-2 text-sm font-medium">{t('link.testChannel')}
      <Input value={value} onChange={event => setValue(event.target.value)} maxLength={4096} autoComplete="off" spellCheck={false} autoCapitalize="off" placeholder={t('link.channelPlaceholder')} />
    </label>
    {value && !previewChannel('chzzk', value) && <p className="mt-2 text-xs text-destructive" role="status">{t('link.invalidChannel')}</p>}
    <SourceObservationPanel preview={preview} settings /></>}
  </section>
}

export function SourceSettings({ adapter, config, resource, canManage, onSaved }: { adapter: Adapter; config: AdapterConfig; resource?: ResourceRef; canManage: boolean; onSaved?: () => void }) {
  const { t } = useI18n()
  const client = useQueryClient()
  const { toast } = useToast()
  const [busy, setBusy] = useState(false)
  const [saved, setSaved] = useState(0)
  const id = adapter.status.id
  const chzzk = !resource && id === 'chzzk'
  const naver = chzzk && sessionFields.every(key => config.schema.fields.some(f => f.key === key && f.control === 'secret'))
  const version = adapter.descriptor?.version || adapter.status.version
  return <>
    {chzzk && version && <p className="mb-2 break-words text-xs text-muted-foreground">{t('link.activeVersion', { version })}</p>}
    {chzzk && !naver && <div className="mb-4 rounded-md border border-border p-3 text-sm" role="status">
      <p>{t('link.sessionUnavailable')}</p>
      {canManage && <Link className="mt-2 inline-block font-medium text-primary hover:underline" to="/plugins">{t('link.registry')}</Link>}
    </div>}
    {naver && <NaverAccess key={'access-' + saved} adapter={adapter} config={config} />}
    <SchemaForm key={saved} schema={config.schema} initialValues={config.effective.values} storedValues={config.stored.values}
      initialSecrets={config.effective.secrets} valueSources={config.value_sources} secretSources={config.secret_sources}
      mode="config" submitLabel={t('adapter.detail.saveSettings')} busy={busy}
      onSubmit={async result => {
        if (busy) return
        if (naver && sessionFields.filter(key => result.secrets[key] || (!result.clearSecrets.includes(key) && config.effective.secrets[key]?.configured)).length === 1) {
          toast(t('adapter.detail.toastSaveFailed'), t('link.pairRequired'), 'error')
          return
        }
        setBusy(true)
        try {
          // Do not retain submitted secrets in the mutation cache. Only the
          // masked server projection can reach query data or a subsequent form.
          const data = await adaptersAPI.saveConfig(id, { resource, values: result.values, secrets: result.secrets, clear_values: result.clearValues, clear_secrets: result.clearSecrets })
          client.setQueryData(qk.config(id, resource), data)
          setSaved(epoch => epoch + 1)
          toast(t('adapter.detail.toastSaved'))
          void client.invalidateQueries({ queryKey: qk.adapter(id) })
          onSaved?.()
        } catch {
          toast(t('adapter.detail.toastSaveFailed'), t('link.saveFailed'), 'error')
        } finally {
          setBusy(false)
        }
      }} />
  </>
}
