import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { createGroupListCache, installGroupListRoute } from './group_cache.js';

const groups = () => ({'1@g.us': {id: '1@g.us', subject: 'Test', participants: [{id: '2@lid'}]}});
function setup(fetch = async () => groups(), options = {}) {
  let time = 1_800_000_000_000, calls = 0, handler;
  const sock = {ev: new EventEmitter(), groupFetchAllParticipating: async () => {calls++; return fetch(sock);}};
  const cache = createGroupListCache({now: () => time, ...options});
  cache.bind(sock);
  installGroupListRoute({get: (_, fn) => {handler = fn;}}, cache, () => true);
  const request = async () => {
    const res = {code: 200, headers: {}, set(k,v) {this.headers[k]=v; return this;}, status(code) {this.code=code; return this;}, json(body) {this.body=body; return this;}};
    await handler({}, res);
    return res;
  };
  return {cache, sock, request, advance: ms => {time+=ms;}, calls: () => calls};
}

test('40 concurrent requests use one upstream query; warm cache uses zero', async () => {
  const s = setup();
  const responses = await Promise.all(Array.from({length:40}, s.request));
  assert.equal(s.calls(), 1);
  for (const r of responses) assert.deepEqual(r.body, [{id:'1@g.us',subject:'Test',size:1}]);
  await Promise.all(Array.from({length:40}, s.request));
  assert.equal(s.calls(), 1);
  s.advance(300_000);
  await s.request();
  assert.equal(s.calls(), 2);
});

test('rate errors suppress retries, back off and never serve expired identity', async () => {
  let fail = false;
  const s = setup(async () => {if(fail) throw new Error('rate-overlimit'); return groups();});
  await s.request(); fail = true; s.advance(300_000);
  let r = await s.request();
  assert.equal(r.code,429); assert.equal(r.headers['Retry-After'],'900');
  for (let i=0;i<40;i++) assert.equal((await s.request()).code,429);
  assert.equal(s.calls(),2);
  s.advance(900_000); r=await s.request();
  assert.equal(r.headers['Retry-After'],'1800'); assert.equal(s.calls(),3);
  s.advance(1800_000); fail=false;
  assert.equal((await s.request()).code,200);
  assert.equal(s.cache.health().fresh,true);
  assert.equal((await s.request()).code,200); assert.equal(s.calls(),4);
});

test('subject and membership notifications invalidate without fetching or extending TTL', async () => {
  let all=groups();
  const s=setup(async () => all); await s.request();
  s.sock.ev.emit('groups.update',[{id:'1@g.us',subject:'Changed'}]);
  assert.equal((await s.request()).code,503); assert.equal(s.calls(),1);
  all={'1@g.us':{...groups()['1@g.us'],subject:'Changed'}};
  s.advance(60_000); assert.equal((await s.request()).body[0].subject,'Changed');
  s.sock.ev.emit('group-participants.update',{id:'1@g.us',action:'remove',participants:['2@lid']});
  assert.equal((await s.request()).code,503); assert.equal(s.calls(),2);
  all={};
  s.advance(60_000); assert.deepEqual((await s.request()).body,[]);
  s.sock.ev.emit('groups.upsert',[groups()['1@g.us']]);
  assert.equal(s.cache.health().fresh,false);
});

test('Baileys self-emitted full metadata is accepted, concurrent revocation is not', async () => {
  const s=setup(async sock => {const all=groups(); sock.ev.emit('groups.update',Object.values(all)); return all;});
  assert.equal((await s.request()).code,200);
  let done;
  const t=setup(() => new Promise(resolve => {done=resolve;}));
  const pending=t.request(); await Promise.resolve();
  t.sock.ev.emit('group-participants.update',{id:'1@g.us',action:'remove'});
  done(groups()); assert.equal((await pending).code,503);
});

test('full metadata notification racing a fetch cannot revive an old subject', async () => {
  const s=setup(async sock => {
    sock.ev.emit('groups.update',[{...groups()['1@g.us'],subject:'Changed'}]);
    const all=groups(); sock.ev.emit('groups.update',Object.values(all)); return all;
  });
  assert.equal((await s.request()).code,503);
  assert.equal(s.cache.health().fresh,false);
});

test('upstream Retry-After seconds and HTTP dates are not shortened', async () => {
  for (const value of ['86400',new Date(1_800_000_000_000+86_400_000).toUTCString()]) {
    const s=setup(async () => {throw Object.assign(new Error('rate-overlimit'),{output:{headers:{'retry-after':value}}});});
    assert.equal((await s.request()).headers['Retry-After'],'86400');
  }
});

test('restart retains cooldown only; unknown and malformed metadata fail closed', async () => {
  const dir=mkdtempSync(path.join(tmpdir(),'wa-cache-test-'));
  try {
    const statePath=path.join(dir,'cooldown.json');
    const s=setup(async () => {throw new Error('rate-overlimit');},{statePath});
    await s.request();
    const restarted=setup(undefined,{statePath});
    assert.equal((await restarted.request()).code,429); assert.equal(restarted.calls(),0);
    restarted.advance(900_000); assert.equal((await restarted.request()).code,200);
    const cold=setup(undefined,{statePath});
    assert.equal((await cold.request()).code,503); assert.equal(cold.cache.health().fresh,false);
    writeFileSync(statePath,'broken');
    const corrupt=setup(undefined,{statePath});
    assert.equal((await corrupt.request()).code,503); assert.equal(corrupt.calls(),0);
    for (const bad of [null, [], {'1@g.us':{id:'1@g.us',subject:'Test'}}, {'1@g.us':{...groups()['1@g.us'],id:'3@g.us'}}]) {
      const t=setup(async () => bad);
      assert.equal((await t.request()).code,503); assert.equal(t.cache.health().fresh,false);
    }
  } finally {rmSync(dir,{recursive:true,force:true});}
});

test('disconnect and new socket reject an old in-flight response', async () => {
  let done;
  const s=setup(() => new Promise(resolve => {done=resolve;}));
  const pending=s.request(); await Promise.resolve();
  s.sock.ev.emit('connection.update',{connection:'close'});
  const replacement={ev:new EventEmitter(),groupFetchAllParticipating:async()=>groups()};
  s.cache.bind(replacement); done(groups());
  assert.equal((await pending).code,503);
  assert.equal(s.cache.health().fresh,false);
});
