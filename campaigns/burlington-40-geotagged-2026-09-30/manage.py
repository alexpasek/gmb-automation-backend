import collections, hashlib, html, json, pathlib, shutil, struct, sys, urllib.request, urllib.error, uuid, zipfile

ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
PID='profile-116118369255335894193-13216164164076789103'

def request(path,data=None,content_type='application/json'):
    headers={'User-Agent':'Mozilla/5.0'}
    if data is not None:headers['Content-Type']=content_type
    try:
        with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=90) as r:return json.load(r)
    except urllib.error.HTTPError as e:raise RuntimeError(f'HTTP {e.code}: {e.read().decode()[:2000]}')

def save(c):
    (ROOT/'manifest.json').write_text(json.dumps(c,ensure_ascii=False,indent=2))

def review(c):
    from review_package import render
    render(c)

mode=sys.argv[1]
c=json.loads((ROOT/'manifest.json').read_text())
assert len(c['photos'])==40 and set(collections.Counter(p['neighbourhood'] for p in c['photos']).values())=={2}
assert len({p['sha256'] for p in c['photos']})==40
if mode=='upload':
    for p in c['photos']:
        if p['mediaUrl']:continue
        boundary='photo-'+uuid.uuid4().hex
        data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/burlington-geotagged-40\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{p["id"]}.jpg"\r\nContent-Type: image/jpeg\r\n\r\n').encode()+(ROOT/p['imagePath']).read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
        result=request('/upload',data,'multipart/form-data; boundary='+boundary)
        assert result.get('url') and not result.get('failed'),result
        p['mediaUrl']=result['url'];save(c)
        print('Uploaded',p['id'],flush=True)
elif mode=='publish':
    profiledata=request('/profiles')
    profiles=profiledata if isinstance(profiledata,list) else profiledata.get('profiles',profiledata.get('items',[]))
    profile=next(p for p in profiles if p['profileId']==PID)
    assert profile['city']=='Burlington' and profile['locationId']=='13216164164076789103' and not profile.get('disabled')
    for p in c['photos']:
        if p['status']=='ACCEPTED':continue
        if p['status']=='SUBMITTING':raise RuntimeError('Uncertain prior submission; verify before retry: '+p['id'])
        assert p['mediaUrl']
        p['status']='SUBMITTING';save(c)
        try:
            result=request('/photo-now',json.dumps({'profileId':PID,'mediaUrl':p['mediaUrl'],'caption':p['caption'],'category':'ADDITIONAL'}).encode())
            assert result.get('ok') and result.get('result',{}).get('name'),result
            p['googleResult']=result['result'];p['status']='ACCEPTED';save(c);review(c)
            print('Google accepted',p['id'],flush=True)
        except Exception as e:
            p['error']=str(e);save(c);review(c)
            raise
elif mode=='verify':
    result=request('/photo-latest-debug?profileId='+PID+'&limit=50&pages=3')
    (ROOT/'photos-after.json').write_text(json.dumps(result,indent=2))
    def names(x):
        if isinstance(x,dict):
            if isinstance(x.get('name'),str):yield x['name']
            for v in x.values():yield from names(v)
        elif isinstance(x,list):
            for v in x:yield from names(v)
    returned=set(names(result))
    by_source={x.get('sourceUrl'):x for x in result.get('items',[]) if x.get('sourceUrl')}
    count=0
    for p in c['photos']:
        matched=by_source.get(p['mediaUrl'])
        p['verifiedInGoogleMediaList']=bool(matched) or p.get('googleResult',{}).get('name') in returned
        if matched:
            assert matched.get('description')==p['caption']
            p['listedGoogleResult']=matched
            p['status']='ACCEPTED'
        count+=p['verifiedInGoogleMediaList']
    save(c);review(c)
    print('Accepted:',sum(p['status']=='ACCEPTED' for p in c['photos']),'Listed by Google:',count)
elif mode=='package':
    review(c)
    z=ROOT.parent/'burlington-40-geotagged.zip'
    with zipfile.ZipFile(z,'w',zipfile.ZIP_DEFLATED) as a:
        for name in ['manifest.json','review.html','profile-verification.json','geotag-verification.json','coordinates.json','captions.txt','uploaded-metadata-verification.json','edited-sources.json']:
            if (ROOT/name).exists():a.write(ROOT/name,ROOT.name+'/'+name)
        for p in sorted((ROOT/'images').glob('*.jpg')):a.write(p,ROOT.name+'/images/'+p.name)
    print('Package created',z)
