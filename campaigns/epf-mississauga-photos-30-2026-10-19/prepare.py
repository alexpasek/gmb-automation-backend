import json,pathlib,html,csv
from PIL import Image,ImageDraw,PngImagePlugin
ROOT=pathlib.Path(__file__).parent
sources=json.loads((ROOT/'image-sources.json').read_text());geo={r['neighborhood']:r for r in json.loads((ROOT/'geocoding.json').read_text())}
assert len(sources)==30 and len({p['id'] for p in sources})==30
(ROOT/'images').mkdir(exist_ok=True)
items=[]
for p in sources:
 g=geo[p['neighborhood']];loc=g['result']['location'];lat,lon=round(loc['y'],6),round(loc['x'],6)
 caption=f"EPF Pro Services — popcorn ceiling removal service area: {p['neighborhood']}, Mississauga, Ontario. AI-generated promotional interior illustration, not a completed customer project. Residential service-area reference: {g['result']['address']}. Reference coordinates: {lat}, {lon}. These identify the service area, not a photo capture location or customer address."
 meta=PngImagePlugin.PngInfo()
 meta.add_itxt('Description',caption)
 meta.add_itxt('ServiceArea',json.dumps({'city':'Mississauga','neighborhood':p['neighborhood'],'referenceIntersection':g['result']['address'],'referenceLatitude':lat,'referenceLongitude':lon,'coordinateMeaning':'Residential service-area reference only; not photo capture GPS','source':g['sourceUrl']}))
 meta.add_itxt('ImageOrigin','AI-generated illustration; built-in image_gen')
 path=ROOT/'images'/(p['id']+'-'+p['neighborhood'].lower().replace(' ','-')+'.png')
 with Image.open(p['sourcePath']) as im:im.save(path,pnginfo=meta)
 with Image.open(path) as im:
  assert im.info['Description']==caption and 'ServiceArea' in im.info
  assert im.width>=720 and im.height>=540
 assert path.stat().st_size<5*1024*1024
 items.append({**p,'imagePath':str(path.relative_to(ROOT)),'caption':caption,'referenceLatitude':lat,'referenceLongitude':lon,'referenceIntersection':g['result']['address'],'status':'PREPARED'})
campaign={'name':'EPF Mississauga residential service-area photo gallery — 30 images','profileId':'profile-116118369255335894193-5223601481889907889','profileName':'Popcorn Ceiling Removal - EPF Pro Services','city':'Mississauga','uploadMode':'PHOTO_ONLY','category':'ADDITIONAL','coordinateMeaning':'Service-area reference points, not capture GPS; stored as explicit PNG text metadata and upload description. No EXIF capture coordinates fabricated.','generation':'Built-in image_gen; exact prompts in image-sources.json','neighborhoodCount':15,'status':'PREPARED','items':items}
(ROOT/'campaign.json').write_text(json.dumps(campaign,ensure_ascii=False,indent=2))
for batch in range(3):
 sheet=Image.new('RGB',(1600,3*290),'white');d=ImageDraw.Draw(sheet)
 for j,p in enumerate(items[batch*10:(batch+1)*10]):
  im=Image.open(ROOT/p['imagePath']);im.thumbnail((395,265));x=j%4*400;y=j//4*290;sheet.paste(im,(x,y));d.text((x+5,y+267),p['id']+' '+p['neighborhood'],fill='black')
 sheet.save(ROOT/('contact-sheet-%d.jpg'%batch))
cards=''.join('<article><h2>'+html.escape(p['id']+' · '+p['neighborhood'])+'</h2><img src="'+p['imagePath']+'"><p>'+html.escape(p['caption'])+'</p><a href="https://www.google.com/maps/search/?api=1&query='+str(p['referenceLatitude'])+','+str(p['referenceLongitude'])+'">View service-area reference</a></article>' for p in items)
(ROOT/'preview.html').write_text('<!doctype html><meta charset="utf-8"><title>EPF residential service-area images</title><style>body{font:16px system-ui;max-width:1200px;margin:40px auto;color:#17344b;background:#eef2f5}main{display:grid;grid-template-columns:1fr 1fr;gap:24px}article{padding:24px;background:white;border-radius:12px}img{width:100%}p{line-height:1.5}</style><h1>EPF Pro Services · Mississauga photo gallery</h1><p>30 AI-generated promotional illustrations · 15 residential service areas · reference coordinates are not photo capture locations</p><main>'+cards+'</main>')
with (ROOT/'locations.csv').open('w') as f:
 w=csv.writer(f);w.writerow(['image','neighborhood','reference latitude','reference longitude','reference intersection','meaning'])
 for p in items:w.writerow([p['imagePath'],p['neighborhood'],p['referenceLatitude'],p['referenceLongitude'],p['referenceIntersection'],'service-area reference, not capture location'])
print('Prepared 30 images with explicit service-area metadata and descriptions; no capture GPS.')
