import json,pathlib,subprocess,hashlib,shutil,collections
R=pathlib.Path(__file__).parent
O=R.parent/'burlington-30-2026-09-30'
PAIRS=[('Aldershot','aldershot',['01','12']),('Alton Village','alton-village',['07','20']),('Brant Hills','brant-hills',['05','24']),('Downtown Burlington','central',['04','18']),('Corporate','corporate',[None,None]),('Dynes','dynes',[None,None]),('Elizabeth Gardens','elizabeth-gardens',[None,None]),('Headon Forest','headon-forest',['11',None]),('Longmoor','longmoor',[None,None]),('Millcroft','millcroft',['02','13']),('Mountainside','mountainside',['10','25']),('Palmer','palmer',['14',None]),('Pinedale','pinedale',[None,None]),('Plains','plains',[None,None]),('Roseland','roseland',['03','21']),('Rural Burlington','rural-burlington',[None,None]),('Shoreacres','shoreacres',['15',None]),('Tansley','tansley',['06','28']),('The Orchard','the-orchard',['16',None]),('Tyandaga','tyandaga',['09','19'])]
old={p['id']:p for p in json.loads((O/'campaign.json').read_text())['posts']}
edits=json.loads((R/'edited-sources.json').read_text())
sources={x['slug']:x for x in json.loads((R/'coordinate-candidates.json').read_text())}
selection={'aldershot':1,'central':4,'elizabeth-gardens':2,'headon-forest':1,'the-orchard':3}
photos=[];checks=[];coords=[]
(R/'images').mkdir(exist_ok=True)
for neighbourhood,slug,ids in PAIRS:
    candidate=sources[slug]['candidates'][selection.get(slug,0)]
    lat=round(candidate['latitude'],5);lng=round(candidate['longitude'],5)
    reference=candidate['name']
    if slug=='rural-burlington':reference='Mount Nemo'
    geo={'latitude':lat,'longitude':lng,'referencePoint':reference,'meaning':'Approximate public reference point for the neighbourhood service area; not a camera or job location','source':sources[slug]['source'],'mapSource':candidate['url']}
    coords.append({'neighbourhood':neighbourhood,**geo})
    for number,oldid in enumerate(ids,1):
        editid=neighbourhood.lower().replace(' ','-')+'-'+str(number)
        service=old[oldid]['serviceType'] if oldid else 'Popcorn ceiling removal'
        service_slug=service.lower().replace(' ','-')
        filename=service_slug+'-'+slug+'-burlington-'+str(number)+'.jpg'
        src=O/old[oldid]['imagePath'] if oldid else pathlib.Path(edits[editid])
        dst=R/'images'/filename
        subprocess.run(['sips','-s','format','jpeg','-s','formatOptions','95',str(src),'--out',str(dst)],check=True,stdout=subprocess.PIPE)
        link='https://popcornceilingremovalburlington.ca/services/'+service_slug+'/'
        if service=='Popcorn ceiling removal':
            angle='Plan texture removal, surface repairs and a smooth ceiling finish.' if number==1 else 'Discuss room protection, ceiling preparation, skim coating and the painting scope.'
            keywords=[service+' Burlington','Smooth ceiling finishing',neighbourhood+' Burlington','Popcorn Ceiling Removal Burlington']
        elif service=='Drywall installation':
            angle='Plan new walls and ceilings, joint finishing and a surface ready for primer.'
            keywords=[service+' Burlington','Drywall taping and finishing',neighbourhood+' Burlington','Popcorn Ceiling Removal Burlington']
        else:
            angle='Plan wall preparation, trim details and an interior colour refresh.'
            keywords=[service+' Burlington','Wall and trim painting',neighbourhood+' Burlington','Popcorn Ceiling Removal Burlington']
        caption=f'{service} for homeowners in {neighbourhood}, Burlington. {angle} Learn more: {link} AI-generated service illustration. GPS identifies the neighbourhood service area, not a photographed customer job.'
        args=['exiftool','-overwrite_original',f'-GPSLatitude={lat}','-GPSLatitudeRef=N',f'-GPSLongitude={abs(lng)}','-GPSLongitudeRef=W','-GPSMapDatum=WGS-84','-GPSProcessingMethod=MANUAL SERVICE-AREA REFERENCE',f'-GPSAreaInformation={neighbourhood}, Burlington; service-area reference only',f'-ImageDescription={caption}',f'-UserComment={caption}',f'-XMP-dc:Title={service} - {neighbourhood}, Burlington','-XMP-dc:Creator=Popcorn Ceiling Removal Burlington',f'-XMP-dc:Description={caption}',f'-XMP-dc:Source={link}',f'-XMP-iptcCore:Location={neighbourhood}','-XMP-photoshop:City=Burlington','-XMP-photoshop:State=Ontario','-XMP-photoshop:Country=Canada']
        args.extend('-XMP-dc:Subject+='+k for k in keywords)
        subprocess.run(args+[str(dst)],check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        tags=json.loads(subprocess.check_output(['exiftool','-j','-n','-GPSLatitude','-GPSLongitude','-GPSProcessingMethod','-ImageWidth','-ImageHeight','-Subject','-Title','-City','-Location','-Description',str(dst)]))[0]
        assert abs(tags['GPSLatitude']-lat)<1e-6 and abs(tags['GPSLongitude']-lng)<1e-6
        assert min(tags['ImageWidth'],tags['ImageHeight'])>=720 and 10000<dst.stat().st_size<5*1024*1024
        assert set(tags['Subject'])==set(keywords)
        photos.append(dict(id=editid,neighbourhood=neighbourhood,number=number,service=service,caption=caption,keywords=keywords,website=link,geo=geo,imagePath='images/'+filename,mediaUrl='',category='ADDITIONAL',status='READY',sha256=hashlib.sha256(dst.read_bytes()).hexdigest(),dimensions=[tags['ImageWidth'],tags['ImageHeight']],sourceImage=str(src)))
        checks.append({'id':editid,'tags':tags});print('Verified metadata',editid,flush=True)
assert len(photos)==40 and len({p['sha256'] for p in photos})==40
assert set(collections.Counter(p['neighbourhood'] for p in photos).values())=={2}
(R/'manifest.json').write_text(json.dumps({'profileId':'profile-116118369255335894193-13216164164076789103','businessName':'Popcorn Ceiling removal Burlington','coverageSource':'https://burlingtonneighbourhoods.com/map-of-burlington/','photos':photos},ensure_ascii=False,indent=2))
(R/'geotag-verification.json').write_text(json.dumps(checks,indent=2));(R/'coordinates.json').write_text(json.dumps(coords,indent=2))
