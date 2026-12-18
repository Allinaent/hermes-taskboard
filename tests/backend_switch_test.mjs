import assert from 'node:assert/strict';
import { backendSwitchInfo, modelChoices, switchConversation, selectedConversation } from '../internal/webfs/web/js/attempt-routing.js';

const servers = [
  { id: 'default', name: 'Hermes Default' },
  { id: 'codexworker', name: 'OpenAI Codex' },
];

assert.deepEqual(
  backendSwitchInfo(
    { preferred_server: 'default' },
    { server_id: 'codexworker' },
    servers,
  ),
  {
    desiredID: 'default',
    desiredName: 'Hermes Default',
    currentID: 'codexworker',
    currentName: 'OpenAI Codex',
  },
);

assert.equal(
  backendSwitchInfo(
    { preferred_server: 'default' },
    { server_id: 'default' },
    servers,
  ),
  null,
);
assert.equal(backendSwitchInfo({ preferred_server: '' }, { server_id: 'codexworker' }, servers), null);
assert.equal(backendSwitchInfo({ preferred_server: 'default' }, null, servers), null);

assert.deepEqual(
  backendSwitchInfo(
    { preferred_server: 'new-backend' },
    { server_id: 'old-backend' },
    [],
  ),
  {
    desiredID: 'new-backend',
    desiredName: 'new-backend',
    currentID: 'old-backend',
    currentName: 'old-backend',
  },
);

const attempt = {id:'prior', server_id:'default', model:'gpt-5.6-sol'};
const models = modelChoices([
  {id:'gpt-5.6-sol', root:'gpt-5.6-sol'}, {id:'astra-63', root:'gpt-6.3-astra'},
  {id:'astra-63'}, {id:''}, {},
]);
assert.deepEqual(models, [
  {id:'gpt-5.6-sol', label:'gpt-5.6-sol'}, {id:'astra-63', label:'gpt-6.3-astra'},
]);
const result = await switchConversation(async (url, request) => {
  assert.equal(url, '/api/attempts/prior/target');
  assert.deepEqual(request, {method:'PATCH', body:{server_id:'default', model:'astra-63'}});
  return {attempt:{...attempt, model:'astra-63'}};
}, attempt.id, 'default', 'astra-63');
assert.equal(result.model, 'astra-63');
// Old servers could reply OK without applying the model. Do not show success.
await assert.rejects(switchConversation(async () => ({ok:true, attempt}), 'prior', 'default', 'astra-63'));
assert.equal(attempt.model, 'gpt-5.6-sol');
const rows = [attempt, {id:'newer'}];
assert.equal(selectedConversation(rows, null, 'prior'), 'prior');
assert.equal(selectedConversation(rows, 'newer', 'prior'), 'newer');
assert.equal(selectedConversation(rows, null, 'deleted'), 'newer');
assert.equal(selectedConversation([], null, 'prior'), null);
console.log('backend switch tests passed');
