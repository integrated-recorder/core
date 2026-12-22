// Standalone browser regression: node scripts/test-segment-flow.mjs
// Vite and the stream fixture are test-only, never included in the product.
import assert from 'node:assert/strict'
import { chromium } from '@playwright/test'
import { createServer } from 'vite'
import { fileURLToPath } from 'node:url'
const root = fileURLToPath(new URL('../', import.meta.url))
let response
const server = await createServer({root, server:{watch:null,hmr:false,host:'127.0.0.1',port:0}, plugins:[{
  name:'flow-test',
  resolveId(id){if(id==='virtual:flow-test')return id},
  load(id){if(id==='virtual:flow-test')return `
    import {createElement as h} from 'react'
    import {createRoot} from 'react-dom/client'
    import {QueryClient,QueryClientProvider} from '@tanstack/react-query'
    import '/src/index.css'
    import {SegmentAcquisitionFlow} from '/src/components/recording/segment-acquisition-flow.tsx'
    createRoot(document.querySelector('#app')).render(h(QueryClientProvider,{client:new QueryClient()},h(SegmentAcquisitionFlow,{recordingId:'fixture',active:true})))
  `},
  configureServer(vite) {
    vite.middlewares.use((req,res,next)=>{
      if(req.url.startsWith('/api/recordings/fixture/acquisition-flow?')){
        assert.match(req.url,/stream=1/)
        response=res
        res.writeHead(200,{'Content-Type':'text/event-stream'})
        res.write(': ready\n\n')
      }else if(req.url==='/flow-test'){
        res.setHeader('Content-Type','text/html')
        res.end('<!doctype html><meta name="viewport" content="width=device-width"><div id="app"></div><script type="module" src="/@id/virtual:flow-test"></script>')
      }else next()
    })
  }
}]})
let browser
try{
 await server.listen()
 browser=await chromium.launch({channel:'chrome'})
 const page=await browser.newPage({viewport:{width:700,height:480}})
 const errors=[]
 page.on('pageerror',error=>errors.push(String(error)))
 await page.goto(server.resolvedUrls.local[0]+'flow-test')
 for(let i=0;i<100&&!response;i++)await page.waitForTimeout(50)
 assert.ok(response,errors.join(','))
 let rev=0
 const emit=value=>response.write('data: '+JSON.stringify({...value,recording_id:'fixture',flow_revision:++rev})+'\n\n')
 function snapshot(n,ids,missing=0,retry=0){
   const coords=i=>({track_id:'main',source_epoch:0,discontinuity_sequence:0,sequence:i,presentation_ordinal:i})
   const actors=ids.map((id,k)=>({...coords(id),actor_id:'job'+id,worker_id:'W'+(k+1),node_id:'local',acquisition_class:'live',state:'fetching',total_bytes:100,received_bytes:50,attempt:1}))
   const segments=Array.from({length:Math.min(n,96)},(_,k)=>{
     const i=n-Math.min(n,96)+1+k
     return {...coords(i),observed:true,state:missing===i?'unresolved':ids.includes(i)||retry===i||n===30?'pending':'present',retrying:i===retry,duration_ms:2000}
   })
   const windows=['live','historical'].map((kind,k)=>({...coords(n),id:kind,kind,label:k?'DVR':'Live',first_sequence:n-(k?26:7),last_sequence:n-(k?3:0),first_ordinal:n-(k?26:7),last_ordinal:n-(k?3:0)}))
   return {live:true,state_revision:rev+1,segments,actors,windows,total_ordinals:n,first_ordinal:1,start_ordinal:segments[0].presentation_ordinal}
 }
 const initial=snapshot(30,[1,2,3,30])
 emit(initial)
 const cells=page.locator('.sf-cell'),worker=page.locator('.sf-worker').first(),scroll=page.locator('.sf-scroll')
 await cells.first().waitFor({timeout:5000})
 assert.equal(await cells.count(),30)
 assert.equal(await page.locator('.sf-waiting').count(),26)
 assert.equal(await page.locator('.sf-bracket').count(),2)
 await page.waitForTimeout(700)
 const before=await worker.boundingBox()
 emit({state_revision:1,actors:initial.actors.map(a=>({...a,received_bytes:75}))})
 await page.waitForTimeout(240)
 assert.equal(await cells.first().evaluate(el=>el.style.getPropertyValue('--fraction')),'0.75')
 emit(snapshot(30,[6,2,3,30]))
 await page.waitForTimeout(280)
 const middle=await worker.boundingBox()
 await page.waitForTimeout(650)
 const end=await worker.boundingBox()
 assert.ok(middle.x>before.x&&middle.x<end.x&&middle.y<before.y,JSON.stringify({before,middle,end}))
 emit(snapshot(31,[6,2,3,31],15,14))
 await page.waitForTimeout(110)
 const sliding=await cells.nth(10).boundingBox()
 await page.waitForTimeout(750)
 assert.ok((await cells.nth(10).boundingBox()).x<sliding.x)
 assert.equal(await page.locator('.sf-gap').count(),1)
 assert.equal(await page.locator('.sf-retry').count(),1)
 emit(snapshot(96,[96]))
 await page.waitForTimeout(950)
 assert.equal(await page.locator('.sf-gap').count(),0)
 await scroll.hover()
 await page.mouse.wheel(-480,0)
 await page.waitForTimeout(300)
 const pinned=await scroll.evaluate(el=>el.scrollLeft)
 const anchor=await cells.nth(80).boundingBox()
 emit(snapshot(97,[97]))
 await page.waitForTimeout(800)
 assert.equal(await scroll.evaluate(el=>el.scrollLeft),pinned)
 assert.equal((await cells.nth(80).boundingBox()).x,anchor.x)
 await page.waitForTimeout(5100)
 assert.ok(await scroll.evaluate(el=>Math.abs(el.scrollLeft+el.clientWidth-el.scrollWidth)<2))
 await page.setViewportSize({width:375,height:550})
 await page.waitForTimeout(250)
 assert.ok(await page.evaluate(()=>globalThis.document.documentElement.scrollWidth<=globalThis.innerWidth))
 assert.deepEqual(errors,[])
 console.log('Segment flow browser checks passed')
}finally{
 response?.end()
 await browser?.close()
 await server.close()
}
