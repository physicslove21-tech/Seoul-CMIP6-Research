"""NEX-GDDP-CMIP6 v2.0 Seoul daily grid collector. Python 3 / Colab."""
from pathlib import Path
import calendar, re, tempfile, json, time, threading
import numpy as np
import pandas as pd
import requests
import boto3
from botocore import UNSIGNED
from botocore.config import Config
import netCDF4 as nc
import cftime

BUCKET = 'nex-gddp-cmip6'
ROOT = 'NEX-GDDP-CMIP6/'
TARGET_LAT, TARGET_LON = 37.625, 126.875
S3 = 'https://nex-gddp-cmip6.s3.us-west-2.amazonaws.com/'
NCSS = 'https://ds.nccs.nasa.gov/thredds/ncss/grid/AMES/NEX/GDDP-CMIP6/'
s3 = boto3.client('s3', region_name='us-west-2', config=Config(signature_version=UNSIGNED, connect_timeout=15, read_timeout=60, retries={'max_attempts': 3}))
_nc_lock = threading.Lock()

def prefixes(prefix):
    return [p['Prefix'] for page in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET, Prefix=prefix, Delimiter='/') for p in page.get('CommonPrefixes', [])]

def objects(prefix):
    return [p for page in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET, Prefix=prefix) for p in page.get('Contents', [])]

def select_files(model, scenario, var, first, last):
    base = f'{ROOT}{model}/{scenario}/'
    for member in prefixes(base):
        files = []
        for obj in objects(member + var + '/'):
            match = re.search(r'_(\d{4})_v2\.0\.nc$', obj['Key'])
            if match and first <= int(match[1]) <= last:
                files.append((int(match[1]), obj))
        yield member.rstrip('/').split('/')[-1], sorted(files, key=lambda x: (x[0], x[1]['Key']))

def read_point(path, var, year):
    with _nc_lock, nc.Dataset(str(path)) as ds:
        t, v = ds.variables['time'], ds.variables[var]
        lat, lon = ds.variables['lat'][:], ds.variables['lon'][:]
        i = int(np.argmin(abs(lat-TARGET_LAT)))
        j = int(np.argmin(abs((lon-TARGET_LON+180)%360-180)))
        if abs(float(lat[i])-TARGET_LAT)>1e-4 or abs((float(lon[j])-TARGET_LON+180)%360-180)>1e-4:
            raise ValueError('Unexpected grid coordinates')
        cal = getattr(t,'calendar','standard')
        dates = nc.num2date(t[:], t.units, calendar=cal, only_use_cftime_datetimes=True)
        start = cftime.datetime(year,1,1,calendar=cal)
        end = cftime.datetime(year+1,1,1,calendar=cal)
        expected = (end-start).days
        if len(dates)!=expected or any(d.year!=year for d in dates) or any((b-a).total_seconds()!=86400 for a,b in zip(dates[:-1],dates[1:])) or (dates[0].month,dates[0].day)!=(1,1):
            raise ValueError(f'Incomplete/altered calendar: {cal}, {len(dates)}/{expected}')
        idx = {'time':slice(None), 'lat':i, 'lon':j}
        if set(v.dimensions)!=set(idx): raise ValueError(f'Unexpected dimensions: {v.dimensions}')
        values = np.ma.asarray(v[tuple(idx[x] for x in v.dimensions)],dtype=float).filled(np.nan)
        units = str(v.units).lower()
        if units in ('k','kelvin'): values -= 273.15
        elif units not in ('degc','degree_celsius','degrees_celsius','celsius','degree_c','degrees_c','°c'): raise ValueError(f'Unknown units {units}')
        if not np.isfinite(values).all() or np.any((values < -100)|(values > 80)): raise ValueError('Missing or implausible temperature')
        return pd.DataFrame({'model_date':[d.strftime('%Y-%m-%d') for d in dates], 'calendar':cal, 'year':year, 'month':[d.month for d in dates], 'day':[d.day for d in dates], 'day_index':np.arange(1,len(dates)+1), 'lat':float(lat[i]), 'lon':float(lon[j]),var+'_C':values})

def download(url, dest, params=None, max_bytes=None):
    with requests.get(url,params=params,stream=True,timeout=(15,90)) as r:
        r.raise_for_status()
        n=0
        with open(dest,'wb') as f:
            for chunk in r.iter_content(1024*1024):
                n+=len(chunk)
                if max_bytes and n>max_bytes: raise ValueError('Subset response too large')
                f.write(chunk)
    return n

def fetch(key, var, year, allow_full=False, try_subset=True):
    errors=[]
    with tempfile.TemporaryDirectory() as tmp:
        local=Path(tmp)/'data.nc'
        if try_subset:
            # NCSS may not handle non-Gregorian calendars; only accept validated native output.
            params={'var':var,'north':TARGET_LAT+.01,'south':TARGET_LAT-.01,'east':TARGET_LON+.01,'west':TARGET_LON-.01,'horizStride':1,'time_start':'present','time_end':'present','accept':'netcdf4'}
            # Explicit year dates; 360-day sources end on December 30.
            model=key.split('/')[1]
            lastday=30 if model in {'KACE-1-0-G','UKESM1-0-LL','HadGEM3-GC31-LL','HadGEM3-GC31-MM'} else 31
            params.update(time_start=f'{year}-01-01T00:00:00Z', time_end=f'{year}-12-{lastday}T23:59:59Z')
            try:
                n=download(NCSS+key.removeprefix(ROOT),local,params,max_bytes=10*1024*1024)
                df=read_point(local,var,year)
                # Known 360-day sources must retain their native calendar.
                if lastday==30 and df.calendar.iloc[0]!='360_day': raise ValueError('Subset changed 360-day calendar')
                return df,'NASA NCSS',n
            except Exception as e: errors.append('NCSS: '+str(e))
        if not allow_full: raise RuntimeError('; '.join(errors)+'. Full-file fallback disabled.')
        n=download(S3+key,local)
        return read_point(local,var,year),'AWS full file',n

def collect(models, scenarios, variables, first, last, out, allow_full=False, try_subset=True):
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    log=out/'manifest.jsonl'
    def record(**row):
        with log.open('a',encoding='utf-8') as f: f.write(json.dumps(row,ensure_ascii=False)+'\n')
    if models=='ALL': models=[p.rstrip('/').split('/')[-1] for p in prefixes(ROOT)]
    for model in models:
        for scenario in scenarios:
            lo=max(first,1950 if scenario=='historical' else 2015);hi=min(last,2014 if scenario=='historical' else 2100)
            if lo>hi: continue
            for var in variables:
                groups=list(select_files(model,scenario,var,lo,hi))
                if not groups: record(model=model,scenario=scenario,var=var,status='no_member');continue
                for member, files in groups:
                    found={y for y,_ in files}
                    for y in sorted(set(range(lo,hi+1))-found): record(model=model,scenario=scenario,member=member,var=var,year=y,status='missing_v2')
                    for year,obj in files:
                        key=obj['Key']; name=Path(key).name
                        dest=out/model/scenario/member/var/(name.removesuffix('.nc')+'.csv');dest.parent.mkdir(parents=True,exist_ok=True)
                        if dest.exists(): continue
                        try:
                            df,method,n=fetch(key,var,year,allow_full,try_subset)
                            df.insert(0,'source_key',key)
                            partial=dest.with_suffix('.tmp');df.to_csv(partial,index=False,float_format='%.6f');partial.replace(dest)
                            record(key=key,status='ok',rows=len(df),calendar=df.calendar.iloc[0],method=method,bytes=n,output=str(dest))
                            print(f'OK {model} {scenario} {var} {year}: {len(df)} days, {method}',flush=True)
                        except Exception as e:
                            record(key=key,status='error',error=str(e));print(f'FAIL {key}: {e}',flush=True)
                            # Stop on transfer error to avoid thousands of failed requests. Resume skips completed files.
                            raise
    print('Done:',out)

PILOT_KEY=ROOT+'KACE-1-0-G/ssp245/r1i1p1f1/tasmax/tasmax_day_KACE-1-0-G_ssp245_r1i1p1f1_gr_2027_v2.0.nc'
