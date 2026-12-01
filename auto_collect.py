"""Resumable, bounded CMIP6 collector for GitHub Actions or Colab."""
import argparse, concurrent.futures as cf, json, os, re, subprocess, time, zipfile
from pathlib import Path
from collections import Counter
import nex_seoul_collector as n

MODELS=['KACE-1-0-G','MRI-ESM2-0','MPI-ESM1-2-HR','GFDL-ESM4']
VARS=['tasmax','tas','tasmin']
SCENARIOS=['ssp245','ssp126','ssp370']

def groups(stage):
    # Historical first; priority baseline of 1981–2014, then older years.
    yield from ((m,'historical','tasmax',1981,2014) for m in MODELS)
    yield from ((m,'historical','tasmax',1950,1980) for m in MODELS)
    if stage=='historical_max': return
    yield from ((m,'historical',v,1981,2014) for v in VARS[1:] for m in MODELS)
    yield from ((m,'historical',v,1950,1980) for v in VARS[1:] for m in MODELS)
    yield from ((m,'ssp245',v,2015,2026) for v in VARS for m in MODELS)
    yield from ((m,'ssp245',v,2027,2100) for v in VARS for m in MODELS)
    if stage=='core': return
    yield from ((m,s,v,2015,2100) for s in SCENARIOS[1:] for v in VARS for m in MODELS)

def restore(out,seed):
    if not seed.exists(): return
    with zipfile.ZipFile(seed) as z:
        for name in z.namelist():
            p=Path(name)
            if not name.endswith('.csv') or p.is_absolute() or '..' in p.parts: continue
            target=out/p
            if not target.exists():
                target.parent.mkdir(parents=True,exist_ok=True); target.write_bytes(z.read(name))

def checkpoint(out,git):
    if not git: return
    subprocess.run(['git','add','--',str(out)],check=True)
    if subprocess.run(['git','diff','--cached','--quiet']).returncode==0: return
    subprocess.run(['git','commit','-m','Checkpoint: Seoul CMIP6 data'],check=True)
    subprocess.run(['git','push'],check=True)

def append(out,row):
    with (out/'collector_log.jsonl').open('a',encoding='utf8') as f: f.write(json.dumps(row,ensure_ascii=False)+'\n')

def fetch_one(item,out):
    m,s,v,y,key=item
    dest=out/Path(key.removeprefix(n.ROOT)).with_suffix('.csv')
    if dest.exists(): return ('skip',key,'')
    for attempt in range(2):
        try:
            df,method,size=n.fetch(key,v,y,False,True)
            df.insert(0,'source_key',key)
            dest.parent.mkdir(parents=True,exist_ok=True)
            tmp=dest.with_suffix('.tmp'); df.to_csv(tmp,index=False,float_format='%.6f'); tmp.replace(dest)
            return ('ok',key,f'{len(df)} days / {size} bytes')
        except Exception as e:
            if attempt==0: time.sleep(12)
            else: return ('error',key,str(e))

def run(out,stage,minutes,workers,git=False,seed=Path('seed_data.zip')):
    out=Path(out);out.mkdir(parents=True,exist_ok=True);restore(out,Path(seed));checkpoint(out,git)
    end=time.monotonic()+minutes*60
    cache={}; counts=Counter(); pending=[]; gaps=[]; inventory_errors=[]; consecutive_errors=0
    # List a model/scenario/variable once, not once per year.
    for m,s,v,lo,hi in groups(stage):
        if time.monotonic()>end: break
        k=(m,s,v)
        if k not in cache:
            try: cache[k]=list(n.select_files(m,s,v,1950 if s=='historical' else 2015,2014 if s=='historical' else 2100))
            except Exception as e:
                inventory_errors.append([m,s,v,str(e)]); print('INVENTORY ERROR',k,str(e),flush=True); continue
        members=cache[k]
        if not members:
            gaps.append([m,s,v,'no_member',lo,hi]);continue
        for member, entries in members:
            selected=[(y,o) for y,o in entries if lo<=y<=hi]
            found={y for y,_ in selected}
            gaps.extend([m,s,v,member,y] for y in range(lo,hi+1) if y not in found)
            for y,o in selected:
                key=o['Key']; dest=out/Path(key.removeprefix(n.ROOT)).with_suffix('.csv')
                if dest.exists(): counts['skip']+=1
                else: pending.append((m,s,v,y,key))
    print('Already saved:',counts['skip'],'Pending:',len(pending),'Unavailable:',len(gaps),flush=True)
    (out/'inventory_status.json').write_text(json.dumps({'stage':stage,'available_pending_at_start':len(pending),'unavailable':gaps,'inventory_errors':inventory_errors},ensure_ascii=False,indent=2),encoding='utf8')
    # Small batches, with bounded concurrency and frequent persistent checkpoints.
    with cf.ThreadPoolExecutor(max_workers=workers) as pool:
        for i in range(0,len(pending),workers):
            if time.monotonic()>end or consecutive_errors>=8: break
            futures=[pool.submit(fetch_one,t,out) for t in pending[i:i+workers]]
            for f in cf.as_completed(futures):
                status,key,detail=f.result();counts[status]+=1
                append(out,{'status':status,'key':key,'detail':detail})
                print(status.upper(),key,detail[:250],flush=True)
                consecutive_errors=consecutive_errors+1 if status=='error' else 0
            if (i//workers+1)%5==0: checkpoint(out,git)
            time.sleep(1)
    remaining=sum(not (out/Path(t[4].removeprefix(n.ROOT)).with_suffix('.csv')).exists() for t in pending)
    summary={'stage':stage,'counts':dict(counts),'remaining_discovered':remaining,'unavailable':len(gaps),'inventory_errors':len(inventory_errors),'inventory_complete':time.monotonic()<=end or len(cache)==len(set((m,s,v) for m,s,v,_,_ in groups(stage))), 'saved_csv_total':sum(1 for _ in out.rglob('*.csv'))}
    (out/'progress.json').write_text(json.dumps(summary,indent=2),encoding='utf8');checkpoint(out,git)
    print(json.dumps(summary,indent=2),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--out',default='data');p.add_argument('--stage',choices=['historical_max','core','all'],default='historical_max');p.add_argument('--minutes',type=int,default=90);p.add_argument('--workers',type=int,choices=[1,2],default=2);p.add_argument('--git',action='store_true');p.add_argument('--seed',default='seed_data.zip');a=p.parse_args();run(a.out,a.stage,a.minutes,a.workers,a.git,Path(a.seed))
