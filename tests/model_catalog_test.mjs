import assert from 'node:assert/strict';
import test from 'node:test';
import { modelChoices } from '../internal/webfs/web/js/attempt-routing.js';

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
