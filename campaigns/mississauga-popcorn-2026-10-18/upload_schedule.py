import json,pathlib,urllib.request,uuid,concurrent.futures,collections,zipfile
ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
def request(path,data=None,content_type='application/json'):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None: headers['Content-Type']=content_type
 with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=120) as r:return json.load(r)
campaign=json.loads((ROOT/'campaign.json').read_text())
def upload(p):
 if p.get('mediaUrl'):return p
 asset=ROOT/p['imagePath'];boundary='epf-'+uuid.uuid4().hex
 data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/epf-mississauga-popcorn-20261018\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{p["id"]}.png"\r\nContent-Type: image/png\r\n\r\n').encode()+asset.read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
 result=request('/upload',data,'multipart/form-data; boundary='+boundary)
 assert result.get('url') and not result.get('failed'),result
 p['mediaUrl']=result['url'];print('Uploaded',p['neighborhood'],flush=True);return p
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
 for p in pool.map(upload,campaign['posts']):
  (ROOT/'campaign.json').write_text(json.dumps(campaign,indent=2,ensure_ascii=False))
items=[]
for p in campaign['posts']:
 body={k:p[k] for k in ['postText','cta','linkUrl','mediaUrl']}
 body.update(profileId=campaign['profileId'],serviceType='Popcorn ceiling removal',topicType='STANDARD',autoGenerateSummary=False)
 items.append({'id':p['id'],'profileId':campaign['profileId'],'runAt':p['runAt'],'body':body})
assert len(items)==26 and len({x['body']['mediaUrl'] for x in items})==26
assert set(collections.Counter(x['runAt'][:10] for x in items).values())=={2}
payload={'items':items};(ROOT/'schedule-payload.json').write_text(json.dumps(payload,indent=2,ensure_ascii=False))
before=request('/scheduled-posts');(ROOT/'queue-before.json').write_text(json.dumps(before,indent=2))
ours={x['id'] for x in items};existing={x['id'] for x in before['items']}
assert not [x for x in before['items'] if x['profileId']==campaign['profileId'] and x['id'] not in ours and x['runAt'][:10]>='2026-10-19' and x['runAt'][:10]<='2026-10-31'], 'Unexpected overlapping EPF entries; review required'
missing=[x for x in items if x['id'] not in existing]
if missing:
 result=request('/scheduled-posts/commit',json.dumps({'items':missing}).encode())
 (ROOT/'schedule-response.json').write_text(json.dumps(result,indent=2));assert result.get('ok') and result.get('count')==len(missing),result
after=request('/scheduled-posts');actual={x['id']:x for x in after['items'] if x['id'] in ours}
assert len(actual)==26
for expected in items:
 got=actual[expected['id']]
 assert got['status']=='QUEUED' and got['profileId']==expected['profileId'] and got['runAt']==expected['runAt']
 for k in ['postText','cta','linkUrl','mediaUrl']:assert got['body'][k]==expected['body'][k]
(ROOT/'queue-verified.json').write_text(json.dumps({'items':list(actual.values())},indent=2,ensure_ascii=False))
campaign['status']='QUEUED: 26 posts, October 19–31, 2026, 09:00 and 17:00 America/Toronto. Not yet published to Google.'
for p in campaign['posts']:p['status']='QUEUED'
(ROOT/'campaign.json').write_text(json.dumps(campaign,indent=2,ensure_ascii=False))
with zipfile.ZipFile(str(ROOT.parent/'mississauga-popcorn-2026-10-18.zip'),'w',zipfile.ZIP_DEFLATED) as z:
 for p in ROOT.rglob('*'):
  if p.is_file():z.write(str(p),str(p.relative_to(ROOT)))
print('VERIFIED: all 26 posts queued, exactly two per day, matching profile, text, CTA, image and time.',flush=True)
