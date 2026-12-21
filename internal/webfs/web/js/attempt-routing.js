import { api } from './api.js';

export function backendName(id, servers = []) {
  if (!id) return '';
  const server = servers.find((candidate) => candidate.id === id);
  return server ? (server.name || server.id) : id;
}

// Task preferences only determine new attempts, not the conversation picker.
export function backendSwitchInfo(task, attempt, servers = []) {
  const desiredID = task && task.preferred_server || '';
  const currentID = attempt && attempt.server_id || '';
  if (!desiredID || !currentID || desiredID === currentID) return null;
  return {
    desiredID,
    desiredName: backendName(desiredID, servers),
    currentID,
    currentName: backendName(currentID, servers),
  };
}

export function selectedConversation(rows, active, remembered) {
  return [active, remembered].find(id => id && rows.some(a => a.id === id)) || rows.at(-1)?.id || null;
}

export function modelChoices(models = []) {
  const choices = new Map();
  for (const model of models) {
    if (!model?.id || choices.has(model.id)) continue;
    const provider = model.provider_name || model.provider || '';
    const providerLabel = provider.replace(/^custom:/, '');
    const choice = { id: model.id, label: providerLabel ? providerLabel + ' · ' + (model.root || model.id) : (model.root || model.id) };
    if (providerLabel) choice.provider = providerLabel;
    choices.set(model.id, choice);
  }
  return [...choices.values()];
}

export function groupModelChoices(models = []) {
  const groups = new Map();
  for (const choice of modelChoices(models)) {
    const key = choice.provider || 'hermes';
    if (!groups.has(key)) groups.set(key, { id: key, label: key === 'hermes' ? 'Hermes' : key, options: [] });
    groups.get(key).options.push(choice);
  }
  return [...groups.values()];
}

export async function switchConversation(api, id, serverID, model) {
  const { attempt } = await api('/api/attempts/' + encodeURIComponent(id) + '/target', {
    method: 'PATCH', body: { server_id: serverID, model },
  });
  if (attempt?.id !== id || attempt.server_id !== serverID || attempt.model !== model) {
    throw new Error('Model selection was not saved');
  }
  return attempt;
}

// A model ID is local to its backend. Keep the wire alias distinct from the
// resolved model name and keep the saved selection visible on failed PATCHes.
export const ConversationModel = {
  props: ['attempt', 'task', 'servers', 'saving'],
  emits: ['select'],
  data() {
    return { groups: [], loading: false, generation: 0 };
  },
  computed: {
    selected() { return JSON.stringify([this.attempt.server_id, this.attempt.model]); },
    options() { return this.groups.flatMap(g => g.options); },
    missing() { return !this.options.some(o => o.value === this.selected); },
    busy() { return !['completed', 'cancelled', 'failed'].includes(this.attempt.state); },
    mismatch() { return backendSwitchInfo(this.task, this.attempt, this.servers); },
    unavailable() { return this.groups.filter(g => !g.options.length).map(g => g.name).join(', '); },
  },
  watch: {
    servers: { immediate: true, handler: 'load' },
  },
  methods: {
    async load() {
      const generation = ++this.generation;
      this.loading = true;
      const groups = await Promise.all(this.servers.map(async (s) => {
        const name = s.name || s.id;
        let models = [];
        try {
          const data = await api('/api/servers/' + encodeURIComponent(s.id) + '/models');
          models = modelChoices(data.models);
        } catch { /* Keep other backends usable; expose retry below. */ }
        return { id: s.id, name, options: models.map(m => ({
          value: JSON.stringify([s.id, m.id]), server: s.id, model: m.id,
          label: name + ' · ' + m.label,
        })) };
      }));
      if (this.generation !== generation) return;
      this.groups = groups;
      this.loading = false;
    },
    choose(event) {
      const option = this.options.find(o => o.value === event.target.value);
      event.target.value = this.selected;
      if (!option || option.value === this.selected || this.busy || this.saving) return;
      if (option.server !== this.attempt.server_id &&
          !window.confirm(this.$t('confirm.switch_attempt.body', { backend: option.label }))) return;
      this.$emit('select', option);
    },
  },
  template: `
    <div class="conversation-model">
      <label>{{ $t('attempt.switch_model') }}
        <select :value="selected" @change="choose" :disabled="busy || loading || saving || !options.length"
                :aria-label="$t('attempt.switch_model')">
          <option v-if="missing" :value="selected" disabled>{{ attempt.server_id }} · {{ attempt.model }}</option>
          <optgroup v-for="group in groups" :key="group.id" :label="group.name">
            <option v-for="o in group.options" :key="o.value" :value="o.value">{{ o.label }}</option>
          </optgroup>
        </select>
      </label>
      <span v-if="busy">{{ $t('attempt.switch_busy') }}</span>
      <span v-else-if="saving || loading" role="status">{{ $t('attempt.loading') }}</span>
      <span v-else-if="mismatch">{{ $t('attempt.new_default', { backend: mismatch.desiredName }) }}</span>
      <span v-if="unavailable" class="model-error" role="alert">
        {{ $t('attempt.catalog_error', { backend: unavailable }) }}
        <button type="button" class="small" @click="load" :disabled="loading || saving">{{ $t('attempt.reload_models') }}</button>
      </span>
    </div>
  `,
};