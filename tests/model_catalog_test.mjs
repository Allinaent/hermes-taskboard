import assert from 'node:assert/strict';
import test from 'node:test';
import { groupModelChoices, modelChoices } from '../internal/webfs/web/js/attempt-routing.js';

test('model catalog keeps every advertised Hermes alias and readable root label', () => {
  assert.deepEqual(modelChoices([
    { id: 'gpt-5.6-sol', root: 'gpt-5.6-sol' },
    { id: 'astra-63', root: 'gpt-6.3-astra' },
    { id: 'gpt-6-astra', root: 'gpt-6-astra' },
    { id: 'astra-63', root: 'duplicate' },
  ]), [
    { id: 'gpt-5.6-sol', label: 'gpt-5.6-sol' },
    { id: 'astra-63', label: 'gpt-6.3-astra' },
    { id: 'gpt-6-astra', label: 'gpt-6-astra' },
  ]);
});

test('provider-qualified aliases remain distinct when providers share a model id', () => {
  assert.deepEqual(modelChoices([
    { id: 'custom:ding-gpt::gpt-6.3-astra', root: 'gpt-6.3-astra', provider: 'custom:ding-gpt' },
    { id: 'custom:other::gpt-6.3-astra', root: 'gpt-6.3-astra', provider: 'custom:other' },
  ]), [
    { id: 'custom:ding-gpt::gpt-6.3-astra', label: 'ding-gpt · gpt-6.3-astra', provider: 'ding-gpt' },
    { id: 'custom:other::gpt-6.3-astra', label: 'other · gpt-6.3-astra', provider: 'other' },
  ]);
});

test('model picker groups authenticated providers like /model', () => {
  assert.deepEqual(groupModelChoices([
    { id: 'gpt-5.6-sol', root: 'gpt-5.6-sol' },
    { id: 'custom:ding-gpt::gpt-6.3-astra', root: 'gpt-6.3-astra', provider: 'custom:ding-gpt' },
  ]), [
    { id: 'hermes', label: 'Hermes', options: [{ id: 'gpt-5.6-sol', label: 'gpt-5.6-sol' }] },
    { id: 'ding-gpt', label: 'ding-gpt', options: [{ id: 'custom:ding-gpt::gpt-6.3-astra', label: 'ding-gpt · gpt-6.3-astra', provider: 'ding-gpt' }] },
  ]);
});
