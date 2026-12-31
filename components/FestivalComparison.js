import {useState} from 'react';

const usd = new Intl.NumberFormat('en-US',{style:'currency',currency:'USD'});
const show = (v,cash=false) => Number.isFinite(v) ? (cash ? usd.format(v) : v.toLocaleString('en-US')) : '—';

function Pair({row,field}) {
  const a=row.current[field], b=row.prior?.[field];
  return <td className="px-3 py-3 align-top text-right tabular-nums whitespace-nowrap">
    <div className="font-semibold">{show(a,field!=='tickets')}</div>
    <div className="text-gray-500">{show(b,field!=='tickets')}</div>
    {Number.isFinite(a) && b>0 && <div className="text-xs text-indigo-700">{a>b?'+':''}{((a-b)*100/b).toFixed(1)}%</div>}
  </td>
}

export default function FestivalComparison({report}) {
  const [archive,setArchive]=useState(false);
  if (!report) return null;
  if (report.state!=='ready') return <p role="status" className="mb-4 p-3 text-sm bg-amber-50">Same-days-out comparisons {report.state==='pending'?'are preparing':'need a fresh verified read'}. Unverified values are hidden.</p>;
  const pairs=report.rows.filter(r=>r.prior && (archive ? r.days===0 : r.days>0));
  const unmatched=report.rows.filter(r=>!r.prior);
  return <section className="bg-white rounded-xl border mb-5 overflow-hidden">
    <div className="p-4 flex flex-wrap justify-between gap-3">
      <div><h2 className="font-bold">{archive?'Through opening day (T−0)':'Same days out · festival comparison'}</h2>
      <p className="text-sm text-gray-600">Report date {report.asof} · Current edition above prior year · Shadow analysis</p></div>
      <button type="button" className="text-sm font-medium text-indigo-700" onClick={()=>setArchive(!archive)}>{archive?'Upcoming festivals':'Through opening day (T−0)'}</button>
    </div>
    {archive && <p className="px-4 pb-3 text-sm text-gray-700">Each edition stops at the end of its first public day, even if the festival continues. Tickets purchased by then for any session count. Later sales and spend fall outside this comparison.</p>}
    <div className="overflow-auto max-h-96"><table className="text-sm w-full">
      <thead className="sticky top-0 bg-gray-50 text-right text-xs text-gray-600"><tr>
        <th className="text-left px-4 py-2">Festival / cutoffs</th>
        {['Days out','Tickets','Gross','Identified Meta spend','Blended spend / ticket'].map(t=><th className="px-3" key={t}>{t}</th>)}
      </tr></thead>
      <tbody>{pairs.map(r=><tr key={r.series+r.year} className="border-t">
        <td className="px-4 py-3"><div className="font-medium">{r.name}</div>
          <div className="text-xs text-gray-600">{r.current.through} vs {r.prior.through}</div>
          <div className="text-xs text-amber-800">{[...new Set([...r.current.notes,...r.prior.notes])].join(' · ')}</div></td>
        <td className="text-right px-3">{r.days}</td>
        {['tickets','gross','spend','blended'].map(f=><Pair key={f} row={r} field={f}/>)}
      </tr>)}</tbody>
    </table></div>
    {!pairs.length && <p className="p-4">No matching editions in this view.</p>}
    {!archive && unmatched.length>0 && <details className="px-4 py-2 text-sm"><summary className="cursor-pointer">No matched prior year ({unmatched.length})</summary>{unmatched.map(r=><div key={r.series+r.year}>{r.name} · {r.current.day}</div>)}</details>}
    <p className="px-4 py-3 text-xs text-gray-600 bg-gray-50">Blended spend per ticket divides identified Meta spend by all captured tickets, including tickets without ad attribution. It does not measure paid acquisition cost. The first session sets the cutoff. Sales use local days, Meta uses Pacific days up to 365 days before opening, after the prior edition closes. Dashes indicate missing evidence. {report.unassigned_ad_days.toLocaleString()} ad-days across the accounts remain unassigned. {report.missing_creatives} ads lack creative detail. These estimates are independent of the existing campaign controls and legacy spend totals.</p>
  </section>;
}
