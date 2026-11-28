import json,pathlib,urllib.request,uuid,sys,datetime,concurrent.futures,zipfile,html
ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
def request(path,data=None,content_type='application/json',method=None):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None:headers['Content-Type']=content_type
 with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers,method=method),timeout=90) as r:return json.load(r)
def save(c):
 (ROOT/'campaign.json').write_text(json.dumps(c,indent=2,ensure_ascii=False))
def package(c):
 posts=c['posts'];pid=c['profileId']
 items=[dict(id=p['id'],profileId=pid,runAt=p['runAt'],body=dict(profileId=pid,postText=p['postText'],cta='CALL_NOW',phone=c['phone'],linkUrl='',mediaUrl=p.get('mediaUrl',''),serviceType='Popcorn ceiling removal',topicType='STANDARD',autoGenerateSummary=False)) for p in posts]
 (ROOT/'schedule-payload.json').write_text(json.dumps({'items':items},indent=2,ensure_ascii=False))
 cards=''.join('<article><h2>'+str(i+1)+'. '+html.escape(p['topic'])+'</h2><p>'+p['localTime']+' · '+p['status']+'</p><img src="'+p['imagePath']+'"><pre>'+html.escape(p['postText'])+'</pre><p class="call">Call Now · '+c['phone']+'</p></article>' for i,p in enumerate(posts))
 (ROOT/'preview.html').write_text('<!doctype html><meta charset="utf-8"><title>Milton call-only campaign</title><style>body{font:17px/1.6 system-ui;max-width:960px;margin:40px auto;padding:20px;background:#eef2f4;color:#183149}article{padding:28px;background:white;border-radius:12px;margin:28px 0}img{width:100%}pre{font:inherit;white-space:pre-wrap}.call{background:#173650;color:white;padding:12px}</style><h1>Milton: 30 daily popcorn ceiling removal posts</h1><p>Popcorn Ceiling Removal PRO · '+c['phone']+'<br>November 2–December 1, 2026 · 10:00 America/Toronto<br>15 unbranded illustrations rotated twice.</p>'+cards)
 return items
c=json.loads((ROOT/'campaign.json').read_text())
if sys.argv[1]=='upload':
 media={p['imagePath']:p['mediaUrl'] for p in c['posts'] if p.get('mediaUrl')}
 for p in c['posts']:
  path=p['imagePath']
  if path not in media:
   asset=ROOT/path;assert 10000<asset.stat().st_size<5*1024*1024
   boundary='milton-'+uuid.uuid4().hex
   data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/milton-callonly-20261101\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{asset.name}"\r\nContent-Type: image/png\r\n\r\n').encode()+asset.read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
   result=request('/upload',data,'multipart/form-data; boundary='+boundary);assert result.get('url'),result;media[path]=result['url'];print('Uploaded',asset.name,flush=True)
  p['mediaUrl']=media[path];save(c)
 package(c)
elif sys.argv[1]=='schedule':
 items=package(c);ours={p['id'] for p in items};assert len(items)==len(ours)==30
 assert len({p['body']['mediaUrl'] for p in items})==15
 assert len({p['body']['postText'] for p in items})==30
 for p in items:
  assert p['profileId']==c['profileId'] and p['body']['cta']=='CALL_NOW'
  assert not p['body']['linkUrl'] and 'http' not in p['body']['postText'].lower() and 'epf' not in p['body']['postText'].lower()
  assert datetime.datetime.fromisoformat(p['runAt'].replace('Z','+00:00'))>datetime.datetime.now(datetime.timezone.utc)
 def check(url):
  with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=45) as r:assert r.status==200 and r.headers.get('Content-Type','').startswith('image/')
 with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:list(pool.map(check,{p['body']['mediaUrl'] for p in items}))
 before=request('/scheduled-posts');(ROOT/'queue-before.json').write_text(json.dumps(before,indent=2))
 assert not [p for p in before['items'] if p['id'] not in ours and p['profileId']==c['profileId'] and c['start']<=p['runAt'][:10]<=c['end']],'Overlapping Milton queue'
 profiles=request('/profiles')['profiles'];profile=next(p for p in profiles if p['profileId']==c['profileId']);(ROOT/'profile-at-commit.json').write_text(json.dumps(profile,indent=2))
 patch=json.loads((ROOT/'defaults-patch.json').read_text())
 # Authorized call-only posting preference; sparse update changes only this profile.
 result=request('/profiles/'+c['profileId']+'/defaults',json.dumps(patch).encode(),method='PATCH');assert result.get('ok')
 after_profiles=request('/profiles')['profiles'];after_profile=next(p for p in after_profiles if p['profileId']==c['profileId'])
 assert all(after_profile['defaults'].get(k)==v for k,v in patch.items())
 assert {p['profileId']:p for p in profiles if p['profileId']!=c['profileId']}=={p['profileId']:p for p in after_profiles if p['profileId']!=c['profileId']}
 (ROOT/'profile-verified.json').write_text(json.dumps(after_profile,indent=2))
 existing={p['id'] for p in before['items']};missing=[p for p in items if p['id'] not in existing]
 if missing:
  result=request('/scheduled-posts/commit',json.dumps({'items':missing}).encode());assert result.get('ok') and result.get('count')==len(missing);(ROOT/'schedule-response.json').write_text(json.dumps(result,indent=2))
 after=request('/scheduled-posts');actual={p['id']:p for p in after['items'] if p['id'] in ours};assert len(actual)==30
 for p in items:
  got=actual[p['id']];assert got['status']=='QUEUED' and got['profileId']==p['profileId'] and got['runAt']==p['runAt']
  for k in ['postText','cta','phone','linkUrl','mediaUrl']:assert got['body'][k]==p['body'][k]
 assert {p['id']:p for p in before['items'] if p['id'] not in ours}=={p['id']:p for p in after['items'] if p['id'] not in ours}
 (ROOT/'queue-verified.json').write_text(json.dumps({'items':list(actual.values())},indent=2,ensure_ascii=False))
 c['status']='QUEUED: 30 call-only posts; not yet published to Google.'
 for p in c['posts']:p['status']='QUEUED'
 save(c);package(c)
 with zipfile.ZipFile(str(ROOT)+'.zip','w',zipfile.ZIP_DEFLATED) as z:
  for name in ['campaign.json','posts.txt','preview.html','schedule-payload.json','queue-verified.json','image-manifest.json']:
   z.write(ROOT/name,name)
  for path in (ROOT/'images').glob('*.png'):z.write(path,'images/'+path.name)
 print('VERIFIED 30 daily posts, 15 images, CALL_NOW, correct phone, empty links and no brand references. Automatic profile links cleared. Other profiles and queues unchanged.',flush=True)
elif sys.argv[1]=='package':package(c)
else:raise ValueError('Use upload, schedule or package')
