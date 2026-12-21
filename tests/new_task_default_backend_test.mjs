import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import test from 'node:test';

const source = await readFile(new URL('../internal/webfs/web/js/app.js', import.meta.url), 'utf8');
const start = source.indexOf('const NewTaskModal = {');
const end = source.indexOf('// ---- File upload helpers', start);
assert.ok(start >= 0 && end > start, 'new-task component exists');

function createModal(servers) {
  const requests = [];
  const component = vm.runInNewContext(source.slice(start, end) + '\nNewTaskModal;', {
    DescriptionEditor: {}, TagInput: {}, DependencyPicker: {},
    api: async (url, options) => { requests.push({ url, ...options }); return {}; },
    toast: (message) => { throw new Error(message); },
    t: (key) => key,
  });
  const instance = { $root: { state: { servers } }, $emit() {} };
  Object.assign(instance, component.data.call(instance));
  instance.form.title = 'Default backend regression';
  instance.canSave = component.computed.canSave.call(instance);
  return { instance, component, requests, save: () => component.methods.save.call(instance) };
}

const servers = [
  { id: 'default', model: 'gpt-5.6-sol', is_default: false },
  { id: 'codexworker', model: 'gpt-6-astra', is_default: true },
];

test('normal new-task form selects and submits the configured default backend', async () => {
  const modal = createModal(servers);
  assert.equal(modal.instance.form.preferred_server, 'codexworker');
  await modal.save();
  assert.equal(modal.requests.length, 1);
  assert.equal(modal.requests[0].url, '/api/tasks');
  assert.equal(modal.requests[0].method, 'POST');
  assert.equal(modal.requests[0].body.preferred_server, 'codexworker');
  assert.equal(modal.requests[0].body.status, 'draft');
});

test('explicit automatic load balancing is preserved when saving', async () => {
  const modal = createModal(servers);
  modal.instance.form.preferred_server = '';
  await modal.save();
  assert.equal(modal.requests[0].body.preferred_server, '');
});

test('a manually selected backend is preserved when saving', async () => {
  const modal = createModal(servers);
  modal.instance.form.preferred_server = 'default';
  await modal.save();
  assert.equal(modal.requests[0].body.preferred_server, 'default');
});

test('no configured default retains automatic routing', () => {
  assert.equal(createModal([]).instance.form.preferred_server, '');
  assert.equal(createModal([{ id: 'other', is_default: false }]).instance.form.preferred_server, '');
});

test('default selection is configuration-driven, not hardcoded to Codex', () => {
  const modal = createModal([{ id: 'another-worker', is_default: true }]);
  assert.equal(modal.instance.form.preferred_server, 'another-worker');
});

test('new-task form submits the selected reasoning effort', async () => {
  const modal = createModal(servers);
  modal.instance.form.reasoning_effort = 'high';
  await modal.save();
  assert.equal(modal.requests[0].body.reasoning_effort, 'high');
});

test('new-task form can select and persist every advertised model alias', async () => {
  const modal = createModal([
    { id: 'default', model: 'gpt-5.6-sol', is_default: true,
      models: [{ id: 'gpt-5.6-sol', root: 'gpt-5.6-sol' }, { id: 'astra-63', root: 'gpt-6.3-astra' }] },
  ]);
  const options = modal.component.computed.selectedModelOptions.call(modal.instance);
  assert.deepEqual(options.map((m) => m.id), ['gpt-5.6-sol', 'astra-63']);
  modal.instance.form.preferred_model = 'astra-63';
  assert.equal(modal.instance.form.preferred_server, 'default');
  assert.equal(modal.instance.form.preferred_model, 'astra-63');
  await modal.save();
  assert.equal(modal.requests[0].body.preferred_model, 'astra-63');
});
