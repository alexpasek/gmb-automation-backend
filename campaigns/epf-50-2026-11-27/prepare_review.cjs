const fs = require('fs');
const path = require('path');
const sharp = require('../../node_modules/sharp');
const root=__dirname;
async function main(){
 const posts=JSON.parse(fs.readFileSync(path.join(root,'campaign.json')));
 for(let start=0;start<posts.length;start+=10){
  const composite=[];
  for(const [j,p] of posts.slice(start,start+10).entries()){
   composite.push({input:await sharp(path.join(root,p.imagePath)).resize(460,307).toBuffer(),left:(j%2)*460,top:Math.floor(j/2)*330});
   const label=Buffer.from(`<svg width="460" height="23"><rect width="460" height="23" fill="white"/><text x="10" y="17" font-size="16">${p.i} — ${p.city}</text></svg>`);
   composite.push({input:label,left:(j%2)*460,top:Math.floor(j/2)*330+307});
  }
  await sharp({create:{width:920,height:1650,channels:3,background:'white'}}).composite(composite).png().toFile(path.join(root,`review-${start+1}.png`));
 }
 const escape=s=>s.replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
 fs.writeFileSync(path.join(root,'preview.html'),`<!doctype html><meta charset="utf-8"><title>EPF Pro Services — 50 daily posts</title><style>body{font:16px system-ui;background:#f4f3ef;color:#172b3b;max-width:1000px;margin:40px auto}article{background:white;padding:24px;margin:24px 0;border-radius:16px}img{width:100%;border-radius:8px}p{white-space:pre-line;line-height:1.6}</style><h1>EPF Pro Services — Mississauga</h1><p>50 posts · November 28, 2026–January 16, 2027 · Daily at 10:00 a.m. Toronto time</p>`+posts.map(p=>`<article><h2>${p.i}. ${p.city} · ${p.runAt.slice(0,10)}</h2><img src="${p.imagePath}"><p>${escape(p.postText)}</p><a href="${p.linkUrl}">Learn more</a></article>`).join(''));
}
main().catch(e=>{console.error(e);process.exit(1)});
