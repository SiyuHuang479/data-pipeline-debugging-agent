import {useEffect, useRef, useState, type FormEvent, type ReactNode} from 'react'
import {BookOpen, ShieldCheck, RefreshCw, Search, ArrowRight, Archive, X, AlertCircle, Info} from 'lucide-react'
import {api, errorText} from './api'
import type {Detail, IncidentRecord, RemediationList, RemediationPlan} from './types'

const time=(s:string)=>new Date(s).toLocaleString('en-GB',{timeZone:'UTC'})
const readable=(s:string)=>s.replaceAll('_',' ').replace(/^./, c=>c.toUpperCase())
const activeStatuses=['dispatching','submitted','unknown']
function Status({status}:{status:string}) {
  const cls=['succeeded','reviewed'].includes(status)?'success':['blocked','run_failed'].includes(status)?'failed':['pending','unknown','expired'].includes(status)?'paused':activeStatuses.includes(status)?'running':''
  return <span className={'badge '+cls}>{readable(status)}</span>
}
function Message({children,error=false}:{children:ReactNode;error?:boolean}) {
  return <div className={'limitation notice '+(error?'notice-error':'')} role={error?'alert':'status'}>{error?<AlertCircle className="icon sm"/>:<Info className="icon sm"/>}<span>{children}</span></div>
}
function Heading({title,description,refresh}:{title:string;description:string;refresh:()=>void}) {
  return <div className="page-head"><div><h1>{title}</h1><p>{description}</p></div><button className="btn" onClick={refresh}><RefreshCw className="icon sm"/>Refresh</button></div>
}
function Meta({label,children}:{label:string;children:ReactNode}) {
  return <div className="v4-meta"><span className="small muted">{label}</span><div>{children}</div></div>
}

// Source diagnosis remains visible behind a focused review dialog. We never
// auto-copy raw observations, model output or credentials into long-term memory.
export function ReviewActions({d}:{d:Detail}) {
  const [dialog,setDialog]=useState<'memory'|'plan'|null>(null)
  const [saved,setSaved]=useState(false)
  if(d.status!=='completed'||d.diagnosis?.status!=='diagnosed')return null
  return <div className="report-section">
    <h3>Incident follow-up</h3>
    <div className="actions"><button className="btn" disabled={saved} onClick={()=>setDialog('memory')}><BookOpen className="icon sm"/>{saved?'Incident saved':'Review & save incident'}</button>
      <button className="btn" onClick={()=>setDialog('plan')}><ShieldCheck className="icon sm"/>Prepare rerun</button></div>
    <p className="small muted v4-spaced">Save a reviewed lesson, or prepare a human-approved rerun after manual correction. Neither action runs automatically.</p>
    {dialog&&<ReviewDialog mode={dialog} d={d} close={()=>setDialog(null)} saved={()=>{setSaved(true);setDialog(null)}}/>}
  </div>
}
function ReviewDialog({mode,d,close,saved}:{mode:'memory'|'plan';d:Detail;close:()=>void;saved:()=>void}) {
  const ref=useRef<HTMLDialogElement>(null)
  const [title,setTitle]=useState(''),[symptoms,setSymptoms]=useState(''),[cause,setCause]=useState(''),[lesson,setLesson]=useState('')
  const [note,setNote]=useState(''),[reviewed,setReviewed]=useState(false),[busy,setBusy]=useState(false),[error,setError]=useState('')
  useEffect(()=>{ref.current?.showModal()},[])
  async function submit(e:FormEvent) {
    e.preventDefault();setError('');setBusy(true)
    try{
      if(mode==='memory'){
        await api<IncidentRecord>('/sessions/'+d.session_id+'/memory',{title,symptoms,root_cause:cause,lesson,reviewed})
        saved()
      }else{
        const plan=await api<RemediationPlan>('/sessions/'+d.session_id+'/remediation',{operator_note:note})
        close();location.hash='remediation/'+plan.plan_id
      }
    }catch(e){setError(errorText(e))}
    finally{setBusy(false)}
  }
  return <dialog ref={ref} onCancel={e=>{e.preventDefault();if(!busy)close()}} aria-labelledby="review-title"><form onSubmit={submit}>
    <div className="dialog-head"><h2 id="review-title">{mode==='memory'?'Review incident':'Prepare new DAG run'}</h2><button className="btn ghost icon-only" type="button" onClick={close} disabled={busy} aria-label="Close"><X className="icon"/></button></div>
    <div className="dialog-body"><p className="small muted v4-spaced">Dataset: {d.dataset}</p><p className="mono v4-wrap v4-spaced">{d.run_id}</p>
      {mode==='memory'?<>
        <Message>Summarize only the evidence you verified. Do not copy raw data values, personal details, secrets or full logs into these fields.</Message>
        <label htmlFor="m-title">Incident title</label><input id="m-title" required value={title} onChange={e=>setTitle(e.target.value)} maxLength={100} placeholder="Duplicate order identifier"/>
        <label htmlFor="m-symptoms">Specific symptom keywords / error pattern</label><textarea id="m-symptoms" required value={symptoms} onChange={e=>setSymptoms(e.target.value)} maxLength={400} placeholder="duplicate order_id"/>
        <label htmlFor="m-cause">Reviewed root cause</label><textarea id="m-cause" required value={cause} onChange={e=>setCause(e.target.value)} maxLength={400}/>
        <label htmlFor="m-lesson">Resolution or troubleshooting lesson</label><textarea id="m-lesson" required value={lesson} onChange={e=>setLesson(e.target.value)} maxLength={600} placeholder="If unresolved, describe the next check rather than claiming success."/>
        <label className="checkbox-line"><input type="checkbox" checked={reviewed} onChange={e=>setReviewed(e.target.checked)}/>I reviewed the source evidence and sanitized this historical note.</label>
      </>:<>
        <Message>This is a read-only preflight, not an approval. Correct the CSV manually first. An approved rerun may replace the demo PostgreSQL target table via TRUNCATE + INSERT.</Message>
        <label htmlFor="r-note">Manual correction / reason retry is safe</label><textarea id="r-note" required value={note} onChange={e=>setNote(e.target.value)} maxLength={600} placeholder="Corrected invalid timestamps in the local demo CSV; checked the target is disposable."/>
        <p className="small muted">Preflight verifies the exact failed run, idle DAG, current contract and file versions.</p>
      </>}{error&&<Message error>{error}</Message>}
    </div><div className="dialog-foot"><button className="btn" type="button" onClick={close} disabled={busy}>Cancel</button><button className="btn primary" type="submit" disabled={busy||(mode==='memory'&&!reviewed)}>{busy?'Working…':mode==='memory'?'Save reviewed incident':'Run preflight'}</button></div>
  </form></dialog>
}

export function RelatedIncidents({d}:{d:Detail}) {
  if(!d.memory_enabled)return null
  const records=d.related_incidents??[], presented=d.memory_presented_ids??[]
  return <div className="report-section"><h3>Related incidents</h3>
    {records.length?records.map(r=><article className="v4-incident" key={r.memory_id}>
      <div className="line-between"><strong>{r.title}</strong><span className="small muted">Match {Math.round(r.score*100)}%</span></div>
      <p className="root-desc">{r.lesson}</p><p className="small muted">Matched: {r.matched_terms.join(', ')} · {presented.includes(r.memory_id)?'Presented to finalizer':'Omitted by context budget'}</p>
      <button className="inline-link" onClick={()=>{location.hash='investigation/'+r.source_session_id}}>Open historical source session <ArrowRight className="icon sm"/></button>
    </article>):<p className="small muted">{d.memory_retrieval_status==='error'?'Memory retrieval failed; current diagnosis is unaffected.':d.memory_retrieval_status==='not_started'?'Memory retrieval has not run.':'No matching reviewed incidents were retrieved.'}</p>}
    <p className="small muted v4-spaced">Lexical match score is relevance, not diagnostic confidence. Historical notes are not evidence for this DAG run.</p>
  </div>
}

export function MemoryPage({open}:{open:(id:string)=>void}) {
  const [records,setRecords]=useState<IncidentRecord[]>([]),[search,setSearch]=useState(''),[archived,setArchived]=useState(false),[error,setError]=useState(''),[selected,setSelected]=useState<string|null>(null),[busy,setBusy]=useState(false)
  async function load(){setBusy(true);setError('');try{setRecords(await api<IncidentRecord[]>('/incidents?include_archived='+archived))}catch(e){setError(errorText(e))}finally{setBusy(false)}}
  useEffect(()=>{void load()},[archived])
  const rows=records.filter(r=>[r.title,r.dataset,r.symptoms,r.root_cause,r.lesson].join(' ').toLowerCase().includes(search.toLowerCase()))
  const item=records.find(r=>r.memory_id===selected)
  async function archive(id:string){if(!window.confirm('Archive this incident? It will no longer be retrieved by new investigations.'))return;setError('');try{await api('/incidents/'+id+'/archive',{});setSelected(null);await load()}catch(e){setError(errorText(e))}}
  return <><Heading title="Incident memory" description="Human-reviewed historical notes used as troubleshooting references." refresh={load}/>
    {error&&<Message error>{error}</Message>}
    <section className="section table-section">
      <div className="table-tools"><label className="search"><Search className="icon sm"/><input aria-label="Search memory" value={search} onChange={e=>setSearch(e.target.value)} placeholder="Search incident notes…"/></label><label className="v4-check"><input type="checkbox" checked={archived} onChange={e=>setArchived(e.target.checked)}/>Include archived</label></div>
      <div className="table-scroll"><table className="data-table"><thead><tr><th>Incident</th><th>Dataset</th><th>Symptoms</th><th>Status</th><th>Reviewed (UTC)</th><th/></tr></thead><tbody>
        {rows.map(r=><tr key={r.memory_id}><td><button className="btn link" onClick={()=>setSelected(r.memory_id)}>{r.title}</button><div className="mono muted">{r.memory_id.slice(0,12)}</div></td><td>{r.dataset}</td><td className="v4-truncate" title={r.symptoms}>{r.symptoms}</td><td><Status status={r.archived_at?'archived':'reviewed'}/></td><td>{time(r.created_at)}</td><td><button className="btn link" onClick={()=>open(r.source_session_id)}>Source <ArrowRight className="icon sm"/></button></td></tr>)}
        {!rows.length&&<tr><td className="empty-row" colSpan={6}>{busy?'Loading…':'No matching incident notes. Review a completed failed-run diagnosis to create one.'}</td></tr>}
      </tbody></table></div><div className="table-footer">{rows.length} of {records.length} notes<span>Local SQLite</span></div>
    </section>
    {item&&<section className="section"><div className="section-head"><h2>{item.title}</h2><div className="actions">{!item.archived_at&&<button className="btn" onClick={()=>archive(item.memory_id)}><Archive className="icon sm"/>Archive</button>}<button className="btn" onClick={()=>setSelected(null)}>Close</button></div></div><div className="section-body v4-detail"><Meta label="Source run"><span className="mono">{item.run_id}</span></Meta><Meta label="Evidence IDs">{item.evidence_ids.join(', ')}</Meta><Meta label="Symptoms">{item.symptoms}</Meta><Meta label="Reviewed root cause">{item.root_cause}</Meta><Meta label="Troubleshooting lesson">{item.lesson}</Meta><button className="btn link" onClick={()=>open(item.source_session_id)}>Open source investigation <ArrowRight className="icon sm"/></button></div></section>}
  </>
}

export function RemediationPage({selected,open,inspect}:{selected:string|null;open:(id:string)=>void;inspect:(dataset:string,run_id:string)=>void}) {
  const [data,setData]=useState<RemediationList>({enabled:false,plans:[]}),[loaded,setLoaded]=useState(false),[error,setError]=useState(''),[busy,setBusy]=useState(false)
  async function load(){setError('');try{setData(await api<RemediationList>('/remediation'));setLoaded(true)}catch(e){setError(errorText(e))}}
  useEffect(()=>{void load()},[])
  const p=data.plans.find(x=>x.plan_id===selected)
  const [confirmation,setConfirmation]=useState(''),[ack,setAck]=useState(false)
  useEffect(()=>{setConfirmation('');setAck(false)},[selected])
  function setPlan(x:RemediationPlan){setData(prev=>({...prev,plans:prev.plans.map(p=>p.plan_id===x.plan_id?x:p)}))}
  async function action(kind:'approve'|'reject'|'refresh'){
    if(!p||busy)return
    setBusy(true);setError('')
    try{const x=await api<RemediationPlan>('/remediation/'+p.plan_id+'/'+kind,kind==='approve'?{confirmation,replace_target:ack}:{});setPlan(x);setConfirmation('');setAck(false)}
    catch(e){setError(errorText(e));if(kind==='approve'){setConfirmation('');setAck(false)}}
    finally{setBusy(false)}
  }
  return <><Heading title="Remediation" description="Review, authorize and verify a single new run for a failed demo pipeline." refresh={load}/>
    {loaded&&!data.enabled&&<Message>Execution disabled. Enable local demo remediation on the backend to prepare or approve a rerun. Existing history is still readable.</Message>}
    {error&&<Message error>{error}</Message>}
    <section className="section table-section"><div className="section-head"><h2>Action history</h2><span className="small muted">{data.plans.length} plans</span></div><div className="table-scroll"><table className="data-table"><thead><tr><th>Plan</th><th>Dataset</th><th>Action</th><th>Status</th><th>Updated (UTC)</th><th/></tr></thead><tbody>{data.plans.map(x=><tr key={x.plan_id}><td className="mono">{x.plan_id.slice(0,12)}</td><td>{x.dataset}</td><td>Trigger new run</td><td><Status status={x.status}/></td><td>{time(x.updated_at)}</td><td><button className="btn link" onClick={()=>location.hash='remediation/'+x.plan_id}>Review <ArrowRight className="icon sm"/></button></td></tr>)}
    {!data.plans.length&&<tr><td colSpan={6} className="empty-row">{loaded?'No plans. Prepare a rerun from a completed failed-run investigation.':'Loading plans…'}</td></tr>}</tbody></table></div></section>
    {p&&<div className="workspace v4-plan"><section className="section"><div className="section-head"><h2>Execution audit</h2><Status status={p.status}/></div><div className="section-body"><p className="small muted v4-spaced">{p.message}</p><ol className="v4-audit">{p.audit.map(e=><li key={e.seq}><strong>{readable(e.event)}</strong><div className="small muted">{time(e.created_at)} UTC</div><p>{e.detail}</p></li>)}</ol></div></section>
    <section className="section"><div className="section-head"><h2>Rerun plan</h2><span className="mono muted">{p.plan_id.slice(0,12)}</span></div><div className="section-body v4-detail">
      <Meta label="DAG">{p.dag_id}</Meta><Meta label="Failed source run"><span className="mono">{p.source_run_id}</span><div><button className="btn link" onClick={()=>open(p.source_session_id)}>Open diagnosis</button></div></Meta>
      <Meta label="New run ID"><span className="mono">{p.new_run_id}</span></Meta><Meta label="Target table">{p.target_table}</Meta><Meta label="Preflight">{p.current_contract_valid?'Current CSV passed contract check':'Not validated'} · {time(p.created_at)} UTC</Meta>
      <Meta label="Input SHA-256"><span className="mono muted">{p.input_sha256}</span></Meta>
      <Meta label="Reviewed manual correction">{p.operator_note}</Meta><Meta label="Agent recommendation">{p.recommended_actions.length?p.recommended_actions.join(' · '):p.diagnosis_summary}</Meta>
      <Message error>{p.impact} Approve only for disposable demo data; do not use production credentials.</Message>
      {p.status==='pending'?<form className="v4-approval" onSubmit={e=>{e.preventDefault();void action('approve')}}><h3>Explicit human approval</h3><div className="small muted">Expires {time(p.expires_at)} UTC. The backend revalidates the plan before sending the trigger.</div>
        <label htmlFor="approval-text">Type <span className="mono">{p.confirmation}</span></label><input id="approval-text" value={confirmation} onChange={e=>setConfirmation(e.target.value)} autoComplete="off"/>
        <label className="v4-check"><input type="checkbox" checked={ack} onChange={e=>setAck(e.target.checked)}/>I approve creating this exact run and replacing {p.target_table}.</label>
        <div className="actions"><button className="btn" type="button" disabled={busy} onClick={()=>void action('reject')}>Reject plan</button><button className="btn primary" disabled={!data.enabled||busy||confirmation!==p.confirmation||!ack} type="submit">{busy?'Revalidating…':'Approve & trigger'}</button><button className="btn" type="button" disabled={busy} onClick={()=>action('refresh')}>Check expiration</button></div>
      </form>:<div className="actions">{activeStatuses.includes(p.status)&&<button className="btn" disabled={busy} onClick={()=>action('refresh')}><RefreshCw className="icon sm"/>{busy?'Checking…':'Refresh exact run status'}</button>}{(p.status==='succeeded'||p.status==='run_failed')&&<button className="btn primary" onClick={()=>inspect(p.dataset,p.new_run_id)}>Investigate new run <ArrowRight className="icon sm"/></button>}</div>}
      {p.airflow_state&&<Meta label="Observed new Airflow run state"><Status status={p.airflow_state}/></Meta>}
      {p.status==='unknown'&&<Message>Trigger acceptance is uncertain. Only a read-only status check is allowed; this plan will never send another POST.</Message>}
    </div></section></div>}
    {selected&&loaded&&!p&&<Message error>Plan not in the loaded action history.</Message>}
  </>
}
