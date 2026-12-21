import assert from 'node:assert/strict';
import test from 'node:test';

globalThis.Vue = { ref: value => ({ value }), reactive: value => value };
globalThis.localStorage = { getItem: () => 'zh-CN' };
const { EventStream } = await import('../internal/webfs/web/js/event-stream.js');
const sys = event => ({ kind: 'system', event });
const frame = (type, fields) => ({ kind: 'hermes', data: { type: 'response.' + type, ...fields } });
const call = { type: 'function_call', call_id: 'cmd', name: 'exec_command', status: 'in_progress' };
const output = { type: 'function_call_output', call_id: 'cmd', output: 'ok' };
const text = { type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'checking' }] };
const start = frame('output_item.added', { item: call });
const finish = frame('output_item.done', { item: output });
const end = items => frame('completed', { response: { status: 'completed', output: items } });
function render(events) {
  const vm = { events: events.map((e, seq) => ({ ...e, seq })), $t: key => key };
  EventStream.methods.rebuild.call(vm);
  return vm.messages;
}

test('old completed envelope with an unanswered command warns even outside the 30-event tail', () => {
  for (const prefix of [[], [sys('run_start'), start]]) {
    const messages = render([...prefix, end([call, text]), sys('run_end')]);
    assert.equal(messages.at(-1).kind, 'abnormal');
    assert.equal(messages.at(-1).label.includes('event.unresolved_tools'), true);
    if (prefix.length) assert.equal(messages.find(m => m.kind === 'tool').status, 'unconfirmed');
  }
});

test('a matching result and real answer are not an unresolved command', () => {
  const messages = render([sys('run_start'), start, finish, frame('output_text.delta', { delta: 'done' }), end([call, output, text]), sys('run_end')]);
  assert.equal(messages.find(m => m.kind === 'tool').status, 'completed');
  assert.equal(messages.some(m => m.kind === 'abnormal'), false);
});

test('a tool without a result stays live until settlement; do not carry it into the next turn', () => {
  assert.equal(render([start])[0].status, 'in_progress');
  const messages = render([start, end([call, text]), sys('run_end'), sys('needs_attention'), sys('run_start'), start, finish, end([call, output, text]), sys('run_end')]);
  assert.deepEqual(messages.filter(m => m.kind === 'tool').map(m => m.status), ['unconfirmed', 'completed']);
  assert.equal(messages.filter(m => m.kind === 'abnormal').length, 1);
  assert.equal(messages.at(-1).kind, 'system');
});
