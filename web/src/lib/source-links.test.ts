import { describe, expect, it } from 'vitest'
import type { Adapter } from '@/types/api'
import { acceptsSource, previewChannel, recognizeSource, sourceValue, trustedSource } from './source-links'

const id = 'c096e1b60916fa10233c7bc59c7ca3bb'
const live = 'https://chzzk.naver.com/live/' + id
const home = 'https://chzzk.naver.com/' + id
const videos = home + '/videos?videoType=&sortType=LATEST&page=1'

describe('URL routing before selection', () => {
  it.each([home, live, live + '?share=1', home + '/videos/', videos, home + '/videos?sortType=LATEST&page=10000&videoType=', 'https://m.chzzk.naver.com/live/' + id.toUpperCase() + '/?from=share'])('normalizes %s for older CHZZK descriptors', raw => {
    expect(recognizeSource(raw)).toEqual([{ adapterId: 'chzzk', name: 'CHZZK', field: 'channel', value: id }])
    expect(sourceValue('chzzk', 'channel', raw)).toBe(id)
    expect(previewChannel('chzzk', raw)).toBe(id)
  })
  it('keeps manual input scoped to the chosen field and plugin', () => {
    expect(sourceValue('soop', 'channel', live)).toBe(live)
    expect(sourceValue('chzzk', 'title', live)).toBe(live)
    expect(previewChannel('soop',live)).toBeUndefined()
    expect(previewChannel('chzzk',id)).toBe(id)
    expect(recognizeSource(id)).toEqual([])
  })
  it.each([live + '?token=private', live + '#a', home + '/videos?videoType=&page=0&sortType=LATEST', videos+'&page=2',
    home + '/videos?page=10001&sortType=LATEST&videoType=', 'https://chzzk.naver.com:443/live/'+id,
    'https://chzzk.naver.com@elsewhere.test/live/'+id, 'https://chzzk.naver.com.bad/live/'+id,
    'https://chzzk.naver.com/ignore/../'+id, 'https://chzzk.naver.com/%2f'+id, 'https://chzzk.naver.com/blocked.m3u8',
    'https://naver.me/abc', 'https://127.0.0.1/list.m3u8', 'https://localhost/list.m3u8', 'file:///local.m3u8',
    'https://play.sooplive.com/uid/18446744073709551616', 'https://play.sooplive.com/u/0', 'https://play.sooplive.com/u?next=1',
  ])('does not autoselect or send untrusted input %s', raw => {
    expect(recognizeSource(raw)).toEqual([])
    expect(previewChannel('chzzk', raw)).toBeUndefined()
  })
  it('preserves SOOP broadcast scope and exact HLS inputs without probing the host', () => {
    expect(recognizeSource('https://play.sooplive.co.kr/carol')[0]).toMatchObject({ adapterId:'soop', value:'carol' })
    const url='https://play.afreecatv.com/carol/18446744073709551615'
    expect(previewChannel('soop',url)).toBe(url)
    const hls='https://stream.example.org/user.m3u8?s=123'
    expect(recognizeSource(hls)[0]).toMatchObject({adapterId:'hls', field:'manifest_url', value:hls})
    expect(previewChannel('hls',hls)).toBeUndefined()
  })
  it('checks descriptor, readiness and provenance independently', () => {
    const a: Adapter = { status: { id:'chzzk',state:'ready' }, descriptor:{ id:'chzzk', name:'C',version:'1',protocol_version:1, input_schema:{fields:[{key:'channel', label:'Channel',control:'text'}]},configuration_schema:{fields:[]},media_types:['hls'] } }
    const [choice]=recognizeSource(live)
    expect(acceptsSource(a,choice)).toBe(true)
    expect(trustedSource(a)).toBe(false)
    expect(acceptsSource({...a,status:{...a.status,state:'disabled'}},choice)).toBe(false)
    expect(acceptsSource({...a,descriptor:{...a.descriptor!,id:'other'}},choice)).toBe(false)
    expect(trustedSource({...a,trust:{authority:'custom',provenance:'registry',publisher:'first_party',reviewed:true}})).toBe(false)
    expect(trustedSource({...a,trust:{authority:'official',provenance:'registry',publisher:'first_party',reviewed:true}})).toBe(true)
  })
})
