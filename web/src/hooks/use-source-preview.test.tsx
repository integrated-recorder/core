import { act, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Adapter } from '@/types/api'
import { useSourcePreview } from './use-source-preview'

const adapter: Adapter = {
  status: { id:'chzzk', state:'ready', generation:2 },
  descriptor:{id:'chzzk',name:'CHZZK',protocol_version:1,version:'0.1.1',capabilities:['watch'],
    media_types:['hls'], configuration_schema:{fields:[]}, input_schema:{fields:[{key:'channel',label:'Channel',control:'text'}]}},
  trust: { provenance:'registry', authority:'official', publisher:'first_party', reviewed:true },
}
const a = '1'.repeat(32)
const b = '2'.repeat(32)
const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })
const json = (body: unknown, status = 200) => Response.json(body,{status})

describe('source preview side effects', () => {
  const request = vi.fn<typeof fetch>()
  beforeEach(() => {
    vi.useFakeTimers()
    request.mockReset()
    vi.stubGlobal('fetch', request)
  })
  afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers() })

  it('debounces, only submits the normalized ID and drops a late response even after returning to the same input', async () => {
    let reply!: (result: Response) => void
    request.mockImplementationOnce(() => new Promise<Response>(resolve => { reply=resolve }))
    request.mockResolvedValueOnce(json({state:'live',title:'New'}))
    const {result,rerender} = renderHook((link:string) => useSourcePreview(adapter,link), {initialProps: 'https://m.chzzk.naver.com/live/'+a+'?share=1'})
    await wait(449)
    expect(request).not.toHaveBeenCalled()
    await wait(1)
    expect(request).toHaveBeenCalledTimes(1)
    const [url,opts] = request.mock.calls[0]
    expect(url).toEqual('/api/adapters/chzzk/preview')
    expect(opts).toMatchObject({cache:'no-store',method:'POST',body:JSON.stringify({input:{channel:a}})})
    rerender(b)
    expect(opts?.signal?.aborted).toBe(true)
    rerender(a)
    reply(json({state:'live',title:'Stale'}))
    await wait(10)
    expect(result.current.observation).toBeUndefined()
    await wait(440)
    expect(result.current.observation?.title).toEqual('New')
    rerender(b)
    rerender(a)
    expect(result.current.observation).toBeUndefined()
  })

  it.each([true,false])('requires a new explicit click when the input or trust changes (manual %s)',async manual=>{
    const local=manual ? adapter : {...adapter,trust:undefined}
    request.mockResolvedValueOnce(json({state:'offline'}))
    const {result,rerender} = renderHook((id:string)=> useSourcePreview(local,id,manual),{initialProps:a})
    await wait(900)
    expect(request).not.toHaveBeenCalled()
    act(()=>result.current.request())
    await wait(2)
    expect(result.current.observation?.state).toBe('offline')
    rerender('')
    rerender(a)
    await wait(1000)
    expect(result.current.observation).toBeUndefined()
    expect(request).toHaveBeenCalledTimes(1)
  })

  it('never probes a disabled or mismatched descriptor, secret entry, or invalid link',async()=>{
    const {rerender}=renderHook((value:Adapter)=>useSourcePreview(value,a),{initialProps:{...adapter,status:{...adapter.status,state:'disabled'}} as Adapter})
    await wait(1000)
    rerender({...adapter,descriptor:{...adapter.descriptor!,id:'other'}})
    await wait(1000)
    rerender({...adapter,descriptor:{...adapter.descriptor!,input_schema:{fields:[{key:'channel',label:'Secret',control:'secret'}]}}})
    renderHook(()=>useSourcePreview(adapter,'https://chzzk.naver.com/'+a+'?token=invalid'))
    await wait(1000)
    expect(request).not.toHaveBeenCalled()
  })

  it('retries a busy preview once and presents only the public reason code',async()=>{
    request.mockResolvedValueOnce(json({error_code:'source_busy'},429))
    request.mockResolvedValueOnce(json({error:'not for display',error_code:'source_configuration_required'},400))
    const {result}=renderHook(()=>useSourcePreview(adapter,a))
    await wait(450)
    expect(result.current.loading).toBe(true)
    await wait(2000)
    expect(request).toHaveBeenCalledTimes(2)
    expect(result.current.error).toBe('configuration_required')
    expect(result.current.observation).toBeUndefined()
  })
})
