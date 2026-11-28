"""Upload final assets, then commit and verify only this authorized campaign."""
import json, pathlib, urllib.request, uuid, sys, subprocess

ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
def request(path,data=None,content_type='application/json'):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None:headers['Content-Type']=content_type
 with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=90) as r:
  return json.load(r)
campaign=json.loads((ROOT/'campaign.json').read_text())
if sys.argv[1]=='upload':
 for p in campaign['posts']:
  if p.get('mediaUrl'):continue
  asset=ROOT/p['imagePath']
  if not asset.exists():continue
  assert 10000<asset.stat().st_size<5*1024*1024
  boundary='epf-'+uuid.uuid4().hex
  data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/burlington-30-20260930\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{p["id"]}.png"\r\nContent-Type: image/png\r\n\r\n').encode()+asset.read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
  result=request('/upload',data,'multipart/form-data; boundary='+boundary)
  assert result.get('url') and not result.get('failed'),result
  p['mediaUrl']=result['url']
  (ROOT/'campaign.json').write_text(json.dumps(campaign,ensure_ascii=False,indent=2))
  print('Uploaded image',p['id'],flush=True)
 subprocess.run([sys.executable,str(ROOT/'package_campaign.py')],check=True)
elif sys.argv[1]=='schedule':
 payload=json.loads((ROOT/'schedule-payload.json').read_text())
 assert len(payload['items'])==30
 assert all(x['body']['mediaUrl'] for x in payload['items'])
 assert len({x['body']['mediaUrl'] for x in payload['items']})==30
 before=request('/scheduled-posts')
 (ROOT/'queue-before.json').write_text(json.dumps(before,indent=2))
 ours={x['id'] for x in payload['items']}
 existing={x['id']:x for x in before['items'] if x['id'] in ours}
 if len(existing)!=30:
  # Stable campaign IDs make an interrupted retry idempotent.
  missing=[x for x in payload['items'] if x['id'] not in existing]
  result=request('/scheduled-posts/commit',json.dumps({'items':missing}).encode())
  (ROOT/'schedule-response.json').write_text(json.dumps(result,indent=2))
  assert result.get('ok') and result.get('count')==len(missing),result
 after=request('/scheduled-posts')
 actual={x['id']:x for x in after['items'] if x['id'] in ours}
 assert len(actual)==30
 for expected in payload['items']:
  got=actual[expected['id']]
  assert got['profileId']==expected['profileId'] and got['runAt']==expected['runAt'] and got['status']=='QUEUED'
  for key in ['postText','cta','linkUrl','mediaUrl']:
   assert got['body'][key]==expected['body'][key],(expected['id'],key)
 (ROOT/'queue-verified.json').write_text(json.dumps({'items':list(actual.values())},ensure_ascii=False,indent=2))
 campaign['publicationStatus']='30 posts queued for the Burlington profile for October 1–30, 2026. Not yet published to Google.'
 for p in campaign['posts']:p['status']='QUEUED'
 (ROOT/'campaign.json').write_text(json.dumps(campaign,ensure_ascii=False,indent=2))
 subprocess.run([sys.executable,str(ROOT/'package_campaign.py')],check=True)
 print('Verified all 30 scheduled entries: profile, timestamp, caption, image and CTA match.')
else:raise ValueError('Expected upload or schedule')
