import json,pathlib,urllib.request,uuid,sys,subprocess,datetime,concurrent.futures,zipfile
ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
def request(path,data=None,content_type='application/json'):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None:headers['Content-Type']=content_type
 with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=90) as r:return json.load(r)
campaign=json.loads((ROOT/'campaign.json').read_text())
if sys.argv[1]=='upload':
 for p in campaign['posts']:
  if p.get('mediaUrl'):continue
  asset=ROOT/p['imagePath']
  assert asset.exists(),asset
  assert 10000<asset.stat().st_size<5*1024*1024
  boundary='epf-'+uuid.uuid4().hex
  data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/hamilton-hub-30-20261101\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{p["id"]}.png"\r\nContent-Type: image/png\r\n\r\n').encode()+asset.read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
  result=request('/upload',data,'multipart/form-data; boundary='+boundary)
  assert result.get('url') and not result.get('failed'),result
  p['mediaUrl']=result['url']
  (ROOT/'campaign.json').write_text(json.dumps(campaign,ensure_ascii=False,indent=2))
  print('Uploaded',p['id'],flush=True)
 subprocess.run([sys.executable,str(ROOT/'build_campaign.py')],check=True)
elif sys.argv[1]=='schedule':
 payload=json.loads((ROOT/'schedule-payload.json').read_text());items=payload['items'];ours={p['id'] for p in items}
 assert len(items)==len(ours)==30
 assert len({p['body']['mediaUrl'] for p in items})==30
 assert all(p['profileId']==campaign['profileId'] and p['body']['profileId']==campaign['profileId'] for p in items)
 assert all(datetime.datetime.fromisoformat(p['runAt'].replace('Z','+00:00'))>datetime.datetime.now(datetime.timezone.utc) for p in items)
 def check(url):
  with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=45) as r:
   assert r.status==200 and r.headers.get('Content-Type','').startswith('image/')
  return url
 with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:list(pool.map(check,[p['body']['mediaUrl'] for p in items]))
 before=request('/scheduled-posts');(ROOT/'queue-before.json').write_text(json.dumps(before,indent=2))
 collisions=[p for p in before['items'] if p['id'] not in ours and p['profileId']==campaign['profileId'] and campaign['start']<=p['runAt'][:10]<=campaign['end']]
 assert not collisions,'Unexpected overlapping scheduled posts'
 existing={p['id'] for p in before['items']};missing=[p for p in items if p['id'] not in existing]
 if missing:
  result=request('/scheduled-posts/commit',json.dumps({'items':missing}).encode());(ROOT/'schedule-response.json').write_text(json.dumps(result,indent=2));assert result.get('ok') and result.get('count')==len(missing),result
 after=request('/scheduled-posts');actual={p['id']:p for p in after['items'] if p['id'] in ours};assert len(actual)==30
 for expected in items:
  got=actual[expected['id']]
  assert got['status']=='QUEUED' and got['profileId']==expected['profileId'] and got['runAt']==expected['runAt']
  for key in ['postText','cta','linkUrl','mediaUrl']:assert got['body'][key]==expected['body'][key],(expected['id'],key)
 assert {p['id']:p for p in before['items'] if p['id'] not in ours}=={p['id']:p for p in after['items'] if p['id'] not in ours},'Other queue entries changed'
 (ROOT/'queue-verified.json').write_text(json.dumps({'items':list(actual.values())},ensure_ascii=False,indent=2))
 campaign['status']='QUEUED: 30 daily posts November 2–December 1, 2026, 10:00 America/Toronto; not yet published to Google.'
 for p in campaign['posts']:p['status']='QUEUED'
 (ROOT/'campaign.json').write_text(json.dumps(campaign,ensure_ascii=False,indent=2))
 subprocess.run([sys.executable,str(ROOT/'build_campaign.py')],check=True)
 with zipfile.ZipFile(str(ROOT)+'.zip','w',zipfile.ZIP_DEFLATED) as z:
  for p in ROOT.rglob('*'):
   if p.is_file() and p.suffix in ['.json','.txt','.html','.png']:z.write(p,p.relative_to(ROOT))
 print('VERIFIED: all 30 posts queued with matching profile, time, caption, city link and image. Other scheduled posts unchanged.',flush=True)
else:raise ValueError('Use upload or schedule')
