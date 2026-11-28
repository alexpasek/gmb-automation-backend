import json,pathlib,urllib.request,concurrent.futures,zipfile
ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
def request(path,data=None):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None:headers['Content-Type']='application/json'
 with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=90) as r:return json.load(r)
campaign=json.loads((ROOT/'campaign.json').read_text());payload=json.loads((ROOT/'schedule-payload.json').read_text());items=payload['items'];ours={p['id'] for p in items}
assert len(items)==30 and len(ours)==30 and len({p['runAt'][:10] for p in items})==30
def check_image(url):
 with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=45) as r:
  assert r.status==200 and r.headers.get('Content-Type','').startswith('image/'),url
 return url
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:checked=list(pool.map(check_image,{p['body']['mediaUrl'] for p in items}))
print('Verified all 10 remote image URLs.',flush=True)
before=request('/scheduled-posts');(ROOT/'queue-at-commit.json').write_text(json.dumps(before,indent=2))
assert not [p for p in before['items'] if p['profileId']==campaign['profileId'] and p['id'] not in ours and '2026-10-31'<=p['runAt'][:10]<='2026-11-29'],'Unexpected overlapping Burlington posts'
existing={p['id'] for p in before['items']};missing=[p for p in items if p['id'] not in existing]
if missing:
 result=request('/scheduled-posts/commit',json.dumps({'items':missing}).encode());(ROOT/'schedule-response.json').write_text(json.dumps(result,indent=2));assert result.get('ok') and result.get('count')==len(missing),result
after=request('/scheduled-posts');actual={p['id']:p for p in after['items'] if p['id'] in ours};assert len(actual)==30
for expected in items:
 got=actual[expected['id']];assert got['status']=='QUEUED' and got['profileId']==expected['profileId'] and got['runAt']==expected['runAt']
 for k in ['postText','cta','linkUrl','mediaUrl']:assert got['body'][k]==expected['body'][k]
before_other={p['id']:p for p in before['items'] if p['id'] not in ours};after_other={p['id']:p for p in after['items'] if p['id'] not in ours}
assert before_other==after_other,'Other queue entries changed; inspect snapshots'
(ROOT/'queue-verified.json').write_text(json.dumps({'items':list(actual.values())},indent=2,ensure_ascii=False))
campaign['status']='QUEUED: 30 daily posts, October 31–November 29, 2026 at 09:00 America/Toronto. Not yet published to Google.'
for p in campaign['posts']:p['status']='QUEUED'
(ROOT/'campaign.json').write_text(json.dumps(campaign,indent=2,ensure_ascii=False))
with zipfile.ZipFile(str(ROOT.parent/'burlington-popcorn-30-2026-10-19.zip'),'w',zipfile.ZIP_DEFLATED) as z:
 for name in ['campaign.json','posts.txt','preview.html','schedule-payload.json','queue-verified.json','contact-sheet.jpg']:
  z.write(str(ROOT/name),name)
 for p in (ROOT/'images').glob('*.png'):z.write(str(p),'images/'+p.name)
print('VERIFIED: 30 queued entries, one per day; matching text, profile, links, images and Toronto times. Existing queue unchanged.',flush=True)
