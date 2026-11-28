import pathlib,json,subprocess,hashlib,shutil
R=pathlib.Path(__file__).parent
O=R.parent/'epf-mississauga-30-neighbourhood-photos-2026-09-30'
coords={'Erin Mills':[43.5365546,-79.6856955],'City Centre':[43.5884987,-79.6441075],'Streetsville':[43.5811361,-79.7127963],'Churchill Meadows':[43.5585201,-79.7412753],'Applewood':[43.6088604,-79.5967879],'Lorne Park':[43.5348538,-79.616687],'Clarkson':[43.5110439,-79.6299343],'Meadowvale':[43.5827131,-79.7538171],'Malton':[43.7210703,-79.6418676],'Port Credit':[43.5538827,-79.5842661],'Lakeview':[43.5826574,-79.5706488],'Hurontario':[43.61449,-79.66354],'Sheridan':[43.5299931,-79.6673026],'Cooksville':[43.5802334,-79.6164078],'Mineola':[43.56175,-79.59074]}
c=json.loads((O/'manifest.json').read_text());checks=[]
for p in c['photos']:
    src=O/p['imagePath'];p['imagePath']=p['imagePath'].replace('.png','.jpg');dst=R/p['imagePath']
    subprocess.run(['sips','-s','format','jpeg','-s','formatOptions','95',str(src),'--out',str(dst)],check=True,stdout=subprocess.PIPE)
    lat,lng=coords[p['neighbourhood']]
    p['geo']={'latitude':lat,'longitude':lng,'meaning':'Neighbourhood service-area reference; not a photo capture location','source':'https://mapcarta.com/N13267426955' if p['neighbourhood']=='Hurontario' else 'https://mapcarta.com/N13241090853' if p['neighbourhood']=='Mineola' else 'https://www.mapofmississauga.com/category/neighbourhoods/'}
    p['caption']=f"{p['service']} - {p['neighbourhood']}, Mississauga. EPF Pro Services. AI-generated promotional illustration. Geotag represents the neighbourhood service area, not a photographed job location."
    subprocess.run(['exiftool','-overwrite_original',f'-GPSLatitude={lat}','-GPSLatitudeRef=N',f'-GPSLongitude={abs(lng)}','-GPSLongitudeRef=W','-GPSMapDatum=WGS-84','-GPSProcessingMethod=MANUAL SERVICE-AREA REFERENCE',f'-GPSAreaInformation={p["neighbourhood"]}, Mississauga service area; AI-generated illustration',f'-ImageDescription={p["caption"]}',f'-UserComment={p["caption"]}','-XMP-iptcCore:Location='+p['neighbourhood'],'-XMP-photoshop:City=Mississauga','-XMP-photoshop:State=Ontario','-XMP-photoshop:Country=Canada',str(dst)],check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    tags=json.loads(subprocess.check_output(['exiftool','-j','-n','-GPSLatitude','-GPSLongitude','-GPSProcessingMethod','-GPSAreaInformation','-ImageDescription','-ImageWidth','-ImageHeight',str(dst)]))[0]
    assert abs(tags['GPSLatitude']-lat)<1e-6 and abs(tags['GPSLongitude']-lng)<1e-6
    assert [tags['ImageWidth'],tags['ImageHeight']]==p['dimensions'] and 10000<dst.stat().st_size<5*1024*1024
    p['mediaUrl']='';p['status']='READY';p['sha256']=hashlib.sha256(dst.read_bytes()).hexdigest()
    for key in ['googleResult','listedGoogleResult','verifiedInGoogleMediaList','error','retryReason']:p.pop(key,None)
    checks.append({'id':p['id'],'tags':tags});print('GPS verified',p['id'],flush=True)
(R/'manifest.json').write_text(json.dumps(c,ensure_ascii=False,indent=2));(R/'geotag-verification.json').write_text(json.dumps(checks,indent=2));(R/'coordinates.json').write_text(json.dumps(coords,indent=2))
s=(O/'manage.py').read_text().replace('ai/mississauga-neighbourhood-30','ai/mississauga-geotagged-30').replace('epf-mississauga-30-neighbourhood-photos.zip','epf-mississauga-30-geotagged.zip').replace('25 reused images and five edited neighbourhood labels. Service-area labels describe marketing coverage; these AI illustrations are not customer project evidence and contain no invented capture-location GPS metadata.','All 30 images contain verified EXIF GPS coordinates identifying neighbourhood service-area reference points. These AI illustrations are not customer project evidence; their geotags do not describe camera capture locations. Google may remove metadata from processed copies.').replace("['manifest.json','review.html','profiles.json','edited-sources.json']","['manifest.json','review.html','profiles.json','geotag-verification.json','coordinates.json']").replace('image/png','image/jpeg').replace('.png','.jpg')
(R/'manage.py').write_text(s);shutil.copy2(O/'profiles.json',R/'profiles.json')
