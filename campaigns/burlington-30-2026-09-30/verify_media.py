import concurrent.futures, json, pathlib, struct, urllib.request

ROOT = pathlib.Path(__file__).parent
campaign = json.loads((ROOT / 'campaign.json').read_text())

def verify(post):
    request = urllib.request.Request(post['mediaUrl'], headers={'User-Agent': 'Mozilla/5.0'})
    with urllib.request.urlopen(request, timeout=60) as response:
        header = response.read(24)
        assert response.status == 200 and header[:8] == b'\x89PNG\r\n\x1a\n'
        width, height = struct.unpack('>II', header[16:24])
        assert min(width, height) >= 720
        return {'id': post['id'], 'status': response.status, 'width': width, 'height': height, 'url': post['mediaUrl']}

with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
    results = list(pool.map(verify, campaign['posts']))
assert len(results) == 30
(ROOT / 'public-media-verification.json').write_text(json.dumps(results, indent=2))
print('Verified all 30 public images: HTTP 200, valid PNG, dimensions at least 720px.')
