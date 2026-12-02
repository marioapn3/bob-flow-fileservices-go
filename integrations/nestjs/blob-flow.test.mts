import assert from 'node:assert/strict';
import {test} from 'node:test';
import {BlobFlowClient, readAttachment, useBlobFlowForWrite} from './blob-flow.ts';

test('canary rollback preserves both attachment reference types', async () => {
  assert.equal(useBlobFlowForWrite('chat_attachment', true), true);
  assert.equal(useBlobFlowForWrite('avatar', true), false);
  assert.equal(useBlobFlowForWrite('chat_attachment', false), false);
  const resolver = async () => ({url: 'https://media.example.invalid/signed'});
  assert.equal(await readAttachment({legacyURL: 'https://legacy.example.invalid/photo'}, resolver),
    'https://legacy.example.invalid/photo');
  assert.equal(await readAttachment({fileId: 'file', bindingId: 'binding'}, resolver),
    'https://media.example.invalid/signed');
});

test('service client uses scoped internal endpoints and replays stable binding identity', async (t) => {
  const client = new BlobFlowClient('http://localhost:8080', async () => 'test-service-token');
  const calls: object[] = [];
  t.mock.method(globalThis, 'fetch', async (url: URL, init: RequestInit) => {
    assert.equal(new Headers(init.headers).get('Authorization'), 'Bearer test-service-token');
    if (init.method === 'DELETE') return new Response(null, {status: 204});
    const body = JSON.parse(String(init.body));
    calls.push(body);
    if (url.pathname.endsWith('/bindings')) {
      assert.equal(body.resourceType, 'chat_message');
      return Response.json({bindingId: 'binding'});
    }
    assert.equal(body.bindingId, 'binding');
    assert.equal(body.viewerId, 'viewer');
    return Response.json({url: 'https://media.example.invalid/signed'});
  });
  const first = await client.bindChat('file', 'owner', 'message');
  assert.deepEqual(await client.bindChat('file', 'owner', 'message'), first);
  assert.deepEqual(calls[0], calls[1]);
  assert.equal((await client.share('file', 'binding', 'viewer', 'thumb')).url, 'https://media.example.invalid/signed');
  await client.release('file', 'binding');
});

