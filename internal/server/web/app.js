'use strict';
const $ = (id) => document.getElementById(id);
const storage = 'gemini-router-proxy-key';
let saved = {};
let draft = null;
let timer = 0;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function message(text, bad) {
  $('message').textContent = text;
  $('message').className = bad ? 'bad' : '';
}

async function call(method, path, body) {
  const response = await fetch(path, {
    method,
    headers: { Authorization: `Bearer ${sessionStorage.getItem(storage) || ''}` },
    body: body && JSON.stringify(body),
  });
  const data = await response.json();
  if (!response.ok) throw Object.assign(new Error(data.error?.message || response.statusText), { status: response.status });
  return data;
}

const ms = (value) => (value ? (value < 1000 ? `${value} ms` : `${(value / 1000).toFixed(1)} s`) : '–');
const span = (s) => (s < 90 ? `${s} s` : s < 5400 ? `${Math.round(s / 60)} min` : `${Math.round(s / 3600)} h`);
const reasons = {
  quota_zero: 'no quota for this model', quota_daily: 'daily quota used up', rate_limit: 'rate limited',
  auth: 'key rejected', model_not_found: 'model not available', forbidden_permanent: 'access denied',
  forbidden_quota: 'quota exceeded', timeout: 'timed out', server_error: 'Google overloaded',
};

function state(pair) {
  const why = reasons[pair.cooldown_reason] || pair.cooldown_reason || '';
  const left = pair.cooldown_remaining_seconds;
  if (left) return [`${why}, ${pair.blocked ? 'check in' : 'back in'} ${span(left)}`, pair.blocked ? 'bad' : 'warn'];
  if (pair.blocked) return [`${why}, checking`, 'bad'];
  return pair.healthy ? ['ready', 'ok'] : ['ready to retry', 'warn'];
}

const changed = () => JSON.stringify(draft) !== JSON.stringify(saved);

function renderRoutes(routes) {
  $('routes').replaceChildren(...routes.map((route) => {
    const box = element('fieldset');
    box.append(element('legend', route.name));
    for (const model of route.models) {
      const label = element('label');
      const input = element('input');
      input.type = 'checkbox';
      input.checked = draft[route.name][model.id];
      input.addEventListener('change', () => {
        draft[route.name][model.id] = input.checked;
        $('save').disabled = !changed();
      });
      label.append(input, element('span', model.id));
      const note = model.demoted_seconds ? `overloaded, tried later for ${span(model.demoted_seconds)}` : model.last_resort ? 'last resort' : '';
      if (note) label.append(element('small', note));
      box.append(label);
    }
    return box;
  }));
}

function rows(id, items, build, empty) {
  const list = items.map((item) => {
    const row = element('tr');
    row.append(...build(item));
    return row;
  });
  if (!list.length) {
    const cell = element('td', empty);
    cell.colSpan = 7;
    list.push(element('tr'));
    list[0].append(cell);
  }
  $(id).replaceChildren(...list);
}

function render(stats) {
  const next = Object.fromEntries(stats.routes.map((r) => [r.name, Object.fromEntries(r.models.map((m) => [m.id, m.enabled]))]));
  if (!draft || !changed()) draft = structuredClone(next);
  saved = next;
  // Rebuilding under the pointer would drop keyboard focus.
  if (!$('routes').contains(document.activeElement)) renderRoutes(stats.routes);
  $('save').disabled = !changed();
  $('reset').hidden = !stats.settings_customized;
  $('settings-note').textContent = (stats.settings_customized
    ? 'These choices override the config file.'
    : 'Choose which models each virtual model may use. They are tried from top to bottom.')
    + (stats.settings_persistent ? '' : ' Set state_file in the config to keep changes after a restart.');

  const t = stats.totals;
  $('totals').replaceChildren(...[
    ['Requests', t.requests], ['Answered', t.successes], ['Failed', t.failures],
    ['Fallbacks', t.fallbacks], ['Parallel attempts', t.hedges], ['Parallel attempts that won', t.hedge_wins],
    ['Tokens', t.usage_totals.total_token_count || 0],
  ].map(([name, value]) => {
    const item = element('div');
    item.append(element('dt', name), element('dd', value.toLocaleString('en')));
    return item;
  }));

  rows('pairs', stats.pairs, (p) => {
    const [text, tone] = state(p);
    return [
      element('td', p.model), element('td', p.project), element('td', text, tone),
      element('td', p.successes, 'num'), element('td', p.failures, 'num'), element('td', ms(p.avg_first_byte_ms), 'num'),
      element('td', p.last_error ? p.last_error.split('\n')[0] : '–', 'wrap'),
    ];
  }, 'No projects.');
  rows('history', stats.history.filter((h) => h.type === 'request'), (h) => [
    element('td', new Date(h.time).toLocaleTimeString()), element('td', h.requested_model),
    element('td', h.upstream_model ? `${h.upstream_model} / ${h.project}` : '–'),
    element('td', h.success ? (h.hedged ? 'ok, parallel attempt' : 'ok') : `${h.status_code} ${reasons[h.reason] || h.reason}`, h.success ? 'ok' : 'bad'),
    element('td', h.attempts || 0, 'num'), element('td', ms(h.first_byte_ms), 'num'), element('td', ms(h.duration_ms), 'num'),
  ], 'No requests yet.');
}

async function refresh() {
  clearTimeout(timer);
  if (!sessionStorage.getItem(storage)) return;
  try {
    render(await call('GET', 'api/stats'));
    $('sign-in').hidden = true;
    $('sign-out').hidden = $('content').hidden = false;
    if ($('message').className === 'bad') message('');
  } catch (error) {
    if (error.status === 401) {
      signOut();
      message('This key was not accepted.', true);
      return;
    }
    message(`Cannot load statistics: ${error.message}`, true);
  }
  timer = setTimeout(refresh, 5000);
}

function signOut() {
  clearTimeout(timer);
  sessionStorage.removeItem(storage);
  draft = null;
  $('sign-in').hidden = false;
  $('sign-out').hidden = $('content').hidden = true;
}

async function change(method, body, done) {
  try {
    await call(method, 'api/settings', body);
    draft = null;
    document.activeElement.blur();
    await refresh();
    message(done);
  } catch (error) {
    message(`Settings were not saved: ${error.message}`, true);
  }
}

$('sign-in').addEventListener('submit', (event) => {
  event.preventDefault();
  sessionStorage.setItem(storage, $('key').value.trim());
  $('key').value = '';
  message('');
  refresh();
});
$('sign-out').addEventListener('click', () => { signOut(); message(''); });
$('save').addEventListener('click', () => change('PUT', draft, 'Saved. New requests use these models.'));
$('reset').addEventListener('click', () => change('DELETE', undefined, 'Back to the config file values.'));
refresh();
