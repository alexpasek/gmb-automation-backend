import json,urllib.request,uuid,sys
from pathlib import Path
p=Path(__file__).parent
base='https://gmb-automation-backend.webtoronto22.workers.dev'
def req(path,data=None,ctype='application/json'):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None:headers['Content-Type']=ctype
 with urllib.request.urlopen(urllib.request.Request(base+path,data=data,headers=headers),timeout=90) as r:return json.load(r)
c=json.loads((p/'offers.json').read_text());posts=c['posts']
profile=next(x for x in req('/profiles')['profiles'] if x['profileId']==c['profileId'])
assert profile['businessName']==c['profileName']
# This request must fail locally with the new offer validator; it cannot publish.
try:
 req('/post-now',json.dumps({'profileId':c['profileId'],'topicType':'OFFER','offerTitle':'','offerStart':'invalid','offerEnd':'invalid'}).encode())
 raise AssertionError('Invalid offer unexpectedly accepted')
except urllib.error.HTTPError as e:
 assert e.code==400,(e.code,e.read().decode())
 assert 'Offer title' in e.read().decode(),'New offer validator not deployed'
print('Live offer validation verified',flush=True)
if not posts[0]['body']['mediaUrl']:
 boundary='offer-'+uuid.uuid4().hex
 data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/combined-offers-20261101\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="offer.png"\r\nContent-Type: image/png\r\n\r\n').encode()+(p/'offer.png').read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
 url=req('/upload',data,'multipart/form-data; boundary='+boundary)['url']
 for item in posts:item['body']['mediaUrl']=url
 (p/'offers.json').write_text(json.dumps(c,indent=2))
history=req('/posts/history?profileId='+c['profileId']+'&limit=30')['items']
prior=next((x for x in history if x.get('summary','').startswith(posts[0]['body']['postText']) and x.get('status')=='POSTED'),None)
responsefile=p/'published-response.json'
if not responsefile.exists() and not prior:
 result=req('/post-now',json.dumps(posts[0]['body']).encode())
 responsefile.write_text(json.dumps(result,indent=2))
else:
 result=json.loads(responsefile.read_text()) if responsefile.exists() else {'recoveredFromHistory':prior}
if 'result' in result:
 google=result['result']['data']
 assert google['topicType']=='OFFER' and google['event']['title']==posts[0]['body']['offerTitle']
 assert google['offer']['redeemOnlineUrl']==posts[0]['body']['offerRedeemUrl']
 assert google['offer']['termsConditions']==posts[0]['body']['offerTerms']
 assert result['result']['usedImage'],result
 posts[0]['status']=google.get('state','SUBMITTED');posts[0]['googlePostName']=google['name'];posts[0]['postedUrl']=result['result']['postedUrl']
 print('Google offer:',posts[0]['status'],posts[0]['postedUrl'],flush=True)
else:
 posts[0]['status']='POSTED';posts[0]['postedUrl']=prior['postedUrl']
queue=req('/scheduled-posts')['items'];ids={x['id'] for x in queue}
missing=[{k:x[k] for k in ['id','profileId','runAt','body']} for x in posts[1:] if x['id'] not in ids]
if missing:
 r=req('/scheduled-posts/commit',json.dumps({'items':missing}).encode());assert r.get('ok') and r['count']==len(missing)
after=req('/scheduled-posts')['items'];planned={x['id'] for x in posts[1:]}
for item in posts[1:]:
 actual=next(x for x in after if x['id']==item['id']);assert actual['status']=='QUEUED' and actual['runAt']==item['runAt'] and actual['body']==item['body'];item['status']='QUEUED'
assert {x['id']:x for x in queue if x['id'] not in planned}=={x['id']:x for x in after if x['id'] not in planned}
(p/'offers.json').write_text(json.dumps(c,indent=2))
(p/'verified-queue.json').write_text(json.dumps([x for x in after if x['id'] in planned],indent=2))
print('Verified 1 submitted offer and 2 queued offers; existing queue unchanged.',flush=True)
