import assert from "node:assert/strict";
import {chromium} from "playwright";
const url=process.argv[2],fixtures=[
 ["Filter + sort",["name","age"],[["Diana",28],["Alice",30]]],
 ["Hidden sort key",["name"],[["Charlie"],["Alice"],["Diana"],["Bob"]]],
 ["Offset + limit",["id","name"],[[2,"Bob"],[3,"Charlie"]]],
 ["Alias",["person","age"],[["Bob",22]]],
 ["Empty",["name"],[]],
 ["Limit zero",["name"],[]],
];
const browser=await chromium.launch({headless:true});try{for(const viewport of [{width:1280,height:800},{width:390,height:844}]){const p=await browser.newPage({viewport});let errors=[],req=[];p.on("pageerror",e=>errors.push(String(e)));p.on("request",r=>req.push(r.url()));await p.goto(url);await p.getByText("Native Go WASM ready",{exact:true}).waitFor({timeout:90000});for(const [name,columns,rows] of fixtures){await p.getByRole("button",{name,exact:true}).click();assert.deepEqual(JSON.parse(await p.locator("#raw").textContent()),{columns,rows});assert.equal(await p.locator("#tbody tr").count(),rows.length)}
await p.getByLabel("Read-only SELECT").fill("SELECT id FROM users WHERE age = 22");await p.getByRole("button",{name:"Run native query"}).click();assert.deepEqual(JSON.parse(await p.locator("#raw").textContent()).rows,[[2]]);
for(const sql of ["SELECT name, FROM users","DELETE FROM users","SELECT missing FROM users"]){await p.getByLabel("Read-only SELECT").fill(sql);await p.getByRole("button",{name:"Run native query"}).click();assert.ok(JSON.parse(await p.locator("#raw").textContent()).error);assert.equal(await p.locator("#tbody tr").count(),0)}
await p.getByRole("button",{name:"Reset",exact:true}).click();assert.deepEqual(JSON.parse(await p.locator("#raw").textContent()).rows,fixtures[0][2]);assert.equal(await p.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),true);assert.deepEqual(errors,[]);assert.ok(req.every(r=>r.startsWith(new URL(url).origin)));await p.close()}}finally{await browser.close()}
console.log("Actual Go WASM queries: projection/filter/sort/limit/offset, custom, invalid/recovery, desktop/mobile verified.");
