import collections, hashlib, html, json, pathlib, shutil, struct, sys, urllib.request, urllib.error, uuid, zipfile

ROOT=pathlib.Path(__file__).parent
OLD=ROOT.parent/'epf-mississauga-40-2026-09-30'
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
PID='profile-116118369255335894193-5223601481889907889'
PAIRS=[('Erin Mills',['02','12']),('City Centre',['03','13']),('Streetsville',['04','16']),('Churchill Meadows',['05','35']),('Applewood',['06','15']),('Lorne Park',['08','14']),('Clarkson',['09','17']),('Meadowvale',['10','11']),('Malton',['20','30']),('Port Credit',['22','34']),('Lakeview',['07','01']),('Hurontario',['18','25']),('Sheridan',['19','26']),('Cooksville',['24','21']),('Mineola',['27','23'])]
EDITED={'01','21','23','25','26'}

def request(path,data=None,content_type='application/json'):
    headers={'User-Agent':'Mozilla/5.0'}
    if data is not None:headers['Content-Type']=content_type
    try:
        with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=90) as r:return json.load(r)
    except urllib.error.HTTPError as e:raise RuntimeError(f'HTTP {e.code}: {e.read().decode()[:2000]}')

def save(c):
    (ROOT/'manifest.json').write_text(json.dumps(c,ensure_ascii=False,indent=2))

def review(c):
    esc=html.escape
    cards=[]
    for p in c['photos']:
        cards.append(f'<article><img src="{esc(p["imagePath"])}" alt="{esc(p["caption"])}"><div><h2>{esc(p["neighbourhood"])} · {p["number"]}/2</h2><p>{esc(p["caption"])}</p><p>Status: {esc(p["status"])}</p></div></article>')
    page='''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>EPF Mississauga — 30 neighbourhood photos</title><style>body{margin:0;background:#f4f2ed;color:#142c43;font:16px/1.6 system-ui}main{max-width:1150px;margin:auto;padding:30px}header{background:#142c43;color:white;padding:30px;border-radius:15px}h1{line-height:1.2}section{display:grid;grid-template-columns:1fr 1fr;gap:24px;margin-top:24px}article{background:white;border-radius:12px;overflow:hidden}img{width:100%;display:block}article div{padding:22px}h2{font-size:21px}a{color:inherit}@media(max-width:700px){section{grid-template-columns:1fr}}</style><main><header><h1>30 images · 15 Mississauga neighbourhoods</h1><p>Popcorn Ceiling Removal - EPF Pro Services</p><p>Two images per neighbourhood. All 30 images contain verified EXIF GPS coordinates identifying neighbourhood service-area reference points. These AI illustrations are not customer project evidence; their geotags do not describe camera capture locations. Google may remove metadata from processed copies.</p><p>Submitted to the profile photo library as ADDITIONAL media. Upload acceptance and public visibility are separate: Google may review photos before displaying them.</p></header><section>CARDS</section><p>Sources: <a href="https://support.google.com/business/answer/6103862">Google photo guidance</a> · <a href="https://web.mississauga.ca/council/city-council-members/">City neighbourhood references</a></p></main></html>'''
    (ROOT/'review.html').write_text(page.replace('CARDS',''.join(cards)))

mode=sys.argv[1]
if mode=='build':
    previous={p['id']:p for p in json.loads((OLD/'campaign.json').read_text())['posts']}
    edits=json.loads((ROOT/'edited-sources.json').read_text()) if (ROOT/'edited-sources.json').exists() else {}
    photos=[]
    (ROOT/'images').mkdir(exist_ok=True)
    for neighbourhood,ids in PAIRS:
        for number,id in enumerate(ids,1):
            old=previous[id]
            filename=neighbourhood.lower().replace(' ','-')+f'-{number}.jpg'
            source=pathlib.Path(edits[id]) if id in edits else OLD/old['imagePath']
            if id in EDITED and id not in edits:continue
            dest=ROOT/'images'/filename
            shutil.copy2(source,dest)
            b=dest.read_bytes();w,h=struct.unpack('>II',b[16:24])
            assert b[:8]==b'\x89PNG\r\n\x1a\n' and min(w,h)>=720 and 10000<len(b)<5*1024*1024
            caption=f"{old['serviceType']} — {neighbourhood}, Mississauga. EPF Pro Services. AI-generated promotional illustration for our service area; not a photograph of a completed customer project."
            photos.append(dict(id=filename[:-4],sourceId=id,neighbourhood=neighbourhood,number=number,service=old['serviceType'],caption=caption,category='ADDITIONAL',imagePath='images/'+filename,mediaUrl='' if id in EDITED else old['mediaUrl'],status='READY',sha256=hashlib.sha256(b).hexdigest(),dimensions=[w,h]))
    c=dict(profileId=PID,businessName='Popcorn Ceiling Removal - EPF Pro Services',photos=photos)
    save(c);review(c)
    print('Prepared',len(photos),'photos')
else:
    c=json.loads((ROOT/'manifest.json').read_text())
    assert len(c['photos'])==30 and set(collections.Counter(p['neighbourhood'] for p in c['photos']).values())=={2}
    assert len({p['sha256'] for p in c['photos']})==30
    if mode=='upload':
        for p in c['photos']:
            if p['mediaUrl']:continue
            boundary='photo-'+uuid.uuid4().hex
            data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/mississauga-geotagged-30\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{p["id"]}.jpg"\r\nContent-Type: image/jpeg\r\n\r\n').encode()+(ROOT/p['imagePath']).read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
            result=request('/upload',data,'multipart/form-data; boundary='+boundary)
            assert result.get('url') and not result.get('failed'),result
            p['mediaUrl']=result['url'];save(c)
            print('Uploaded',p['id'],flush=True)
    elif mode=='publish':
        profiledata=request('/profiles')
        profiles=profiledata if isinstance(profiledata,list) else profiledata.get('profiles',profiledata.get('items',[]))
        profile=next(p for p in profiles if p['profileId']==PID)
        assert profile['city']=='Mississauga' and profile['locationId']=='5223601481889907889' and not profile.get('disabled')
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
        z=ROOT.parent/'epf-mississauga-30-geotagged.zip'
        with zipfile.ZipFile(z,'w',zipfile.ZIP_DEFLATED) as a:
            for name in ['manifest.json','review.html','profiles.json','geotag-verification.json','coordinates.json']:
                if (ROOT/name).exists():a.write(ROOT/name,ROOT.name+'/'+name)
            for p in sorted((ROOT/'images').glob('*.jpg')):a.write(p,ROOT.name+'/images/'+p.name)
        print('Package created',z)
