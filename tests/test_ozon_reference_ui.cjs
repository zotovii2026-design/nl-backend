const fs=require('fs'),vm=require('vm'),assert=require('assert');
const ctx={console,Set};vm.createContext(ctx);vm.runInContext(fs.readFileSync('static/js/common-reference.js','utf8'),ctx);
ctx.commonReferenceOzonListings=[{id:'ozon1',product_id:null,seller_sku:'offer1',title:'Real Ozon'}];
const rows=ctx.commonReferenceFlatten([{id:'wb1',name:'WB',listings:[{marketplace:'wildberries'}]}]);
assert.equal(rows.length,2);assert.equal(rows[0].match_state,'WB only');assert.equal(rows[1].match_state,'unmatched');assert.equal(rows[1].id,'unmatched:ozon1');
ctx.commonReferenceOzonListings[0].product_id='wb1';assert.equal(ctx.commonReferenceFlatten([{id:'wb1',listings:[]}]).length,1);
assert.equal(ctx.commonEsc('<script>'), '&lt;script&gt;');
console.log('Ozon UI: unmatched visibility, no duplicate mapped rows, escaping OK');
