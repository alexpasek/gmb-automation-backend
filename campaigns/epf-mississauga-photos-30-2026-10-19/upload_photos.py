import json,pathlib,urllib.request,uuid,concurrent.futures,sys,zipfile
ROOT=pathlib.Path(__file__).parent
BASE='https://gmb-automation-backend.webtoronto22.workers.dev'
def request(path,data=None,content_type='application/json'):
 headers={'User-Agent':'Mozilla/5.0'}
 if data is not None:headers['Content-Type']=content_type
 with urllib.request.urlopen(urllib.request.Request(BASE+path,data=data,headers=headers),timeout=120) as r:return json.load(r)
campaign=json.loads((ROOT/'campaign.json').read_text())
def save():(ROOT/'campaign.json').write_text(json.dumps(campaign,indent=2,ensure_ascii=False))
def upload(p):
 if p.get('mediaUrl'):return p
 asset=ROOT/p['imagePath'];boundary='epf-'+uuid.uuid4().hex
 data=(f'--{boundary}\r\nContent-Disposition: form-data; name="folder"\r\n\r\nai/epf-mississauga-photos-20261019\r\n--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{asset.name}"\r\nContent-Type: image/png\r\n\r\n').encode()+asset.read_bytes()+f'\r\n--{boundary}--\r\n'.encode()
 result=request('/upload',data,'multipart/form-data; boundary='+boundary);assert result.get('url') and not result.get('failed'),result
 p['mediaUrl']=result['url'];p['status']='ASSET_UPLOADED';print('Asset ready',p['id'],p['neighborhood'],flush=True);return p
if sys.argv[1]=='upload':
 with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
  for p in pool.map(upload,campaign['items']):save()
elif sys.argv[1]=='publish':
 limit=int(sys.argv[2]) if len(sys.argv)>2 else 30;count=0
 for p in campaign['items']:
  if p.get('googleMediaName'):continue
  assert p.get('mediaUrl')
  if p.get('status')=='SUBMITTING':raise RuntimeError('Uncertain previous submission: reconcile gallery before retrying '+p['id'])
  p['status']='SUBMITTING';save()
  body={'profileId':campaign['profileId'],'mediaUrl':p['mediaUrl'],'caption':p['caption'],'category':'ADDITIONAL'}
  try:
   response=request('/photo-now',json.dumps(body).encode());p['uploadResponse']=response
   assert response.get('ok') and response.get('result',{}).get('name'),response
   p['googleMediaName']=response['result']['name'];p['googleUrl']=response['result'].get('googleUrl','');p['status']='ACCEPTED_BY_GOOGLE';save()
   print('Google accepted',p['id'],p['neighborhood'],p['googleMediaName'],flush=True)
  except Exception as e:
   p['lastError']=str(e);save();raise
  count+=1
  if count>=limit:break
 if all(p.get('googleMediaName') for p in campaign['items']):campaign['status']='30 photo uploads accepted by Google; gallery verification pending';save()
elif sys.argv[1]=='verify':
 data=request('/photo-latest-debug?profileId='+campaign['profileId']+'&limit=50&pages=3');(ROOT/'gallery-after.json').write_text(json.dumps(data,indent=2))
 def collect(obj):
  names=set()
  if isinstance(obj,dict):
   if isinstance(obj.get('name'),str):names.add(obj['name'])
   for v in obj.values():names.update(collect(v))
  elif isinstance(obj,list):
   for v in obj:names.update(collect(v))
  return names
 names=collect(data);found=0
 by_source={m.get('sourceUrl'):m for m in data.get('items',[]) if m.get('sourceUrl')}
 for p in campaign['items']:
  match=by_source.get(p.get('mediaUrl'))
  p['verifiedInGalleryApi']=bool(match) or p.get('googleMediaName') in names
  if match:
   assert match.get('description')==p['caption']
   assert '/locations/5223601481889907889/media/' in match['name']
   p['googleGalleryName']=match['name'];p['googleUrl']=match.get('googleUrl','')
  if p['verifiedInGalleryApi']:found+=1;p['status']='VERIFIED_IN_GOOGLE_GALLERY'
 campaign['verifiedCount']=found;campaign['status']=f'Google accepted 30 photo uploads; {found}/30 listed in gallery API.';save()
 with zipfile.ZipFile(str(ROOT.parent/'epf-mississauga-photos-30-2026-10-19.zip'),'w',zipfile.ZIP_DEFLATED) as z:
  for name in ['campaign.json','image-sources.json','geocoding.json','locations.csv','preview.html']:
   z.write(str(ROOT/name),name)
  for p in (ROOT/'images').glob('*.png'):z.write(str(p),'images/'+p.name)
 print(campaign['status'],flush=True)
else:raise ValueError('upload, publish or verify')
