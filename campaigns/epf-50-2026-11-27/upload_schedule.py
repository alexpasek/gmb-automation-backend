import json, pathlib, urllib.request, uuid, concurrent.futures, collections, hashlib
ROOT = pathlib.Path(__file__).parent
BASE = 'https://gmb-automation-backend.webtoronto22.workers.dev'
PROFILE = 'profile-116118369255335894193-5223601481889907889'
def request(path, data=None, content_type='application/json'):
    headers = {'User-Agent': 'Mozilla/5.0'}
    if data is not None: headers['Content-Type'] = content_type
    with urllib.request.urlopen(urllib.request.Request(BASE+path, data=data, headers=headers), timeout=120) as r:
        return json.load(r)
posts = json.loads((ROOT/'campaign.json').read_text())
assert len(posts) == 50
assert collections.Counter(p['city'] for p in posts) == {'GTA':10,'Mississauga':10,'Burlington':10,'Oakville':10,'Toronto':10}
assert len({p['runAt'][:10] for p in posts}) == 50
assert len({hashlib.sha256((ROOT/p['imagePath']).read_bytes()).hexdigest() for p in posts}) == 50
def upload(p):
    if p.get('mediaUrl'): return p
    boundary = 'epf-'+uuid.uuid4().hex
    data = (f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\ncampaigns/epf-50-20261127\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{p["id"]}.png"\r\nContent-Type: image/png\r\n\r\n').encode()+(ROOT/p['imagePath']).read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
    result = request('/upload', data, 'multipart/form-data; boundary='+boundary)
    assert result.get('url'), result
    return dict(p, mediaUrl=result['url'])
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
    for p in pool.map(upload, posts):
        posts[p['i']-1] = p
        (ROOT/'campaign.json').write_text(json.dumps(posts, indent=2))
        print('Uploaded', p['i'], flush=True)
items = [{'id':p['id'], 'profileId':PROFILE, 'runAt':p['runAt'], 'body':{'profileId':PROFILE,'postText':p['postText'],'cta':'LEARN_MORE','linkUrl':p['linkUrl'],'mediaUrl':p['mediaUrl'],'serviceType':'Popcorn ceiling removal','topicType':'STANDARD','autoGenerateSummary':False}} for p in posts]
assert len({x['body']['mediaUrl'] for x in items}) == 50
(ROOT/'schedule-payload.json').write_text(json.dumps({'items':items}, indent=2))
before = request('/scheduled-posts')
(ROOT/'queue-before.json').write_text(json.dumps(before, indent=2))
ours = {x['id'] for x in items}
assert not [x for x in before['items'] if x['profileId']==PROFILE and x['status']=='QUEUED' and x['id'] not in ours], 'Unexpected existing posts; review required'
existing = {x['id'] for x in before['items']}
missing = [x for x in items if x['id'] not in existing]
if missing:
    response = request('/scheduled-posts/commit', json.dumps({'items':missing}).encode())
    (ROOT/'schedule-response.json').write_text(json.dumps(response, indent=2))
    assert response.get('ok') and response.get('count')==len(missing), response
after = request('/scheduled-posts')
actual = {x['id']:x for x in after['items'] if x['id'] in ours}
assert len(actual)==50
for x in items:
    a=actual[x['id']]
    assert a['status']=='QUEUED' and a['runAt']==x['runAt'] and a['profileId']==PROFILE
    for k,v in x['body'].items(): assert a['body'][k]==v, (x['id'],k)
(ROOT/'queue-verified.json').write_text(json.dumps(list(actual.values()),indent=2))
print('VERIFIED 50 posts, 50 distinct images, 10 per area, one per day:',items[0]['runAt'],'through',items[-1]['runAt'])
