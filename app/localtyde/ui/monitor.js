const $ = (id) => document.getElementById(id);
const REFRESH = 2000;
const STAGES = {
  CLAIMED: 'Starting', DOWNLOADING: 'Downloading', INSPECTING: 'Checking the video', PROCESSING: 'Processing',
  VALIDATING: 'Checking the result', UPLOADING: 'Uploading', VERIFYING: 'Finishing upload', RETRYING: 'Waiting to retry',
  AWAITING_ACKNOWLEDGEMENT: 'TeleTyde is verifying the stored file', COMPLETED: 'Completed', FAILED: 'Failed',
  RELEASED: 'Returned to the queue', CANCELLED: 'Cancelled', STALE: 'Lease lost',
};
const REASONS = {
  paused: 'You paused new work. Running jobs continue.',
  draining: 'Draining. Running jobs finish, then this worker stays idle until you resume.',
  coordinator_paused: 'TeleTyde has paused new work for every worker.',
  disk_low: 'New work waits because the disk is close to its reserve.',
  memory_low: 'New work waits because memory is close to its reserve.',
  standby: 'Standing by while the previous container finishes. It takes over automatically.',
  stopping: 'This worker is shutting down.',
};
let csrf = '', status = null, received = 0, historyText = '', failText = '', editingLimits = false;

const make = (tag, className = '', text = '') => {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== '') node.textContent = text;
  return node;
};
const set = (node, text) => { if (node.textContent !== text) node.textContent = text; };
const size = (bytes) => {
  if (bytes == null) return '';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  while (bytes >= 1000 && i < 4) { bytes /= 1000; i += 1; }
  return `${bytes.toFixed(i < 2 || bytes >= 100 ? 0 : 1)} ${units[i]}`;
};
const span = (seconds) => {
  if (seconds == null) return '';
  const s = Math.max(0, Math.round(seconds));
  if (s < 60) return `${s} s`;
  return s < 3600 ? `${Math.floor(s / 60)} min ${s % 60} s` : `${Math.floor(s / 3600)} h ${Math.floor(s % 3600 / 60)} min`;
};
const clock = (at) => new Date(at * 1000).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
const plural = (n, one, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;
const stage = (name) => STAGES[name] || name;

function toast(text) {
  set($('toast'), text);
  $('toast').classList.add('show');
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => $('toast').classList.remove('show'), 5000);
}

async function call(path, body) {
  const reply = await fetch(path, {
    cache: 'no-store', signal: AbortSignal.timeout(15000), method: body ? 'POST' : 'GET',
    headers: body ? { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf } : {}, body: body && JSON.stringify(body),
  });
  if (reply.status === 401) { location.replace('/login'); throw new Error('Signed out'); }
  const data = await reply.json().catch(() => ({}));
  if (!reply.ok) throw new Error(typeof data.detail === 'string' ? data.detail : 'The worker refused that request.');
  return data;
}

function laneParts() {
  const node = make('li', 'lane'), head = make('div', 'lane-head'), title = make('button', 'lane-title');
  const rate = make('span', 'lane-rate'), track = make('div', 'track'), read = make('i'), stored = make('b');
  const facts = make('p', 'lane-facts'), parts = {};
  for (const name of ['stage', 'moved', 'left', 'elapsed', 'extra']) facts.append(parts[name] = make('span', name));
  head.append(title, rate);
  track.append(read, stored);
  track.setAttribute('role', 'progressbar');
  node.append(head, track, facts);
  title.addEventListener('click', () => openJob(node.dataset.job));
  return Object.assign(node, { ui: { title, rate, track, read, stored, ...parts } });
}

function drawLane(node, job) {
  const { ui } = node, settling = job.stage === 'AWAITING_ACKNOWLEDGEMENT' || job.stage === 'VERIFYING';
  const stalled = job.idle_seconds > 20 && job.percent < 100;
  node.className = `lane${settling ? ' settling' : ''}${stalled ? ' stalled' : ''}`;
  node.dataset.job = job.job_id;
  set(ui.title, job.title);
  set(ui.rate, stalled ? 'No data arriving' : job.bytes_per_second ? `${size(job.bytes_per_second)}/s` : '');
  const percent = settling ? 100 : Math.min(100, job.percent || 0);
  ui.stored.style.width = `${percent}%`;
  ui.read.style.width = `${job.bytes_received && job.bytes_total ? Math.min(100, 100 * job.bytes_received / job.bytes_total) : 0}%`;
  ui.track.setAttribute('aria-valuenow', Math.round(percent));
  ui.track.setAttribute('aria-label', `${job.title}: ${stage(job.stage)}`);
  set(ui.stage, stage(job.stage));
  set(ui.moved, settling || job.bytes_done == null ? size(job.bytes_total)
    : `${size(job.bytes_done)} of ${size(job.bytes_total)} stored`);
  set(ui.left, job.eta_seconds != null && !settling && !stalled ? `about ${span(job.eta_seconds)} left` : '');
  set(ui.elapsed, `${span(job.elapsed_seconds)} so far`);
  const retries = (job.retry_count || 0) + (job.transfer_retries || 0);
  set(ui.extra, retries ? plural(retries, 'retry', 'retries') : '');
}

function drawLanes(list, jobs, limit, open) {
  const total = Math.max(limit, jobs.length);
  while (list.children.length > total) list.lastChild.remove();
  for (let i = 0; i < total; i += 1) {
    const job = jobs[i], old = list.children[i];
    let node = old;
    if (job && !old?.ui) node = laneParts();
    if (!job && (!old || old.ui)) node = make('li', 'lane free');
    if (node !== old) { if (old) old.replaceWith(node); else list.append(node); }
    if (job) drawLane(node, job);
    else {
      node.className = `lane free${open ? '' : ' closed'}`;
      set(node, open ? 'Free, waiting for the next file' : 'Free, not taking new work');
    }
  }
}

function gauge(id, used, reserve = 0, low = false) {
  const node = $(id);
  node.classList.toggle('low', low);
  node.querySelector('b').style.width = `${Math.min(100, 100 * used)}%`;
  if (node.querySelector('u')) node.querySelector('u').style.width = `${Math.min(100, 100 * reserve)}%`;
}

function headline(s) {
  const moving = s.jobs.filter((job) => job.bytes_per_second), rate = moving.reduce((sum, job) => sum + job.bytes_per_second, 0);
  if (s.worker.phase === 'standby') return 'Standing by';
  if (!s.jobs.length) {
    if (s.intake.drained) return 'Drained. Nothing is running';
    return !s.connection.connected ? 'Not connected to TeleTyde' : s.intake.open ? 'Ready for work' : 'Idle';
  }
  return `${rate ? 'Moving' : 'Working on'} ${plural(s.jobs.length, 'file')}${rate ? ` at ${size(rate)}/s` : ''}`;
}

function draw(s) {
  document.title = `${s.worker.name} monitor`;
  set($('name'), s.worker.name);
  set($('identity'), `${s.worker.id}, version ${s.worker.version}`);
  const age = s.connection.last_heartbeat ? s.server_time - s.connection.last_heartbeat : null;
  const good = s.connection.connected && age < 60;
  $('link').className = `link ${good ? 'good' : 'bad'}`;
  set($('linkText'), good ? `Connected to TeleTyde, heartbeat ${span(age)} ago`
    : !s.connection.token_configured ? 'No worker token is configured'
      : `Not connected${age == null ? '' : `, last heartbeat ${span(age)} ago`}`);
  set($('headline'), headline(s));
  set($('intake'), s.intake.reason ? REASONS[s.intake.reason] || s.intake.reason
    : !good && s.connection.error ? `${s.connection.error}. The worker keeps retrying by itself.` : 'New work is accepted.');
  const paused = !s.intake.accept_jobs;
  $('resume').hidden = !paused;
  $('pause').hidden = paused;
  $('drain').hidden = s.intake.draining || !s.jobs.length;

  const migrations = s.jobs.filter((job) => job.kind === 'migration'), ordinary = s.jobs.filter((job) => job.kind !== 'migration');
  const open = s.intake.open && good;
  drawLanes($('migrationLanes'), migrations, s.slots.migration.limit, open);
  drawLanes($('ordinaryLanes'), ordinary, s.slots.ordinary.limit, open);
  const use = (slot) => slot.used > slot.limit ? `${slot.used} in use, new limit ${slot.limit}`
    : slot.limit ? `${slot.used} of ${plural(slot.limit, 'lane')} in use` : 'Turned off on this worker';
  set($('migrationUse'), use(s.slots.migration));
  set($('ordinaryUse'), use(s.slots.ordinary) + (s.slots.ordinary.limit
    ? s.slots.encoding.limit ? `, ${s.slots.encoding.used} of ${plural(s.slots.encoding.limit, 'encode')}` : ', encoding off' : ''));

  const { cpu_pct: cpu, cpu_count: cores, memory, disk, reserved_bytes: held, memory_reserve_bytes: spare } = s.resources;
  set($('cpu'), `${Math.round(cpu)}% of ${plural(cores, 'core')}`);
  gauge('cpuGauge', cpu / 100);
  set($('memory'), `${size(memory.available_bytes)} free of ${size(memory.total_bytes)}`);
  gauge('memoryGauge', 1 - memory.available_bytes / memory.total_bytes, spare / memory.total_bytes, memory.available_bytes < spare);
  set($('disk'), `${size(disk.free_bytes)} free, ${size(disk.reserve_bytes)} reserve${held ? `, ${size(held)} held by jobs` : ''}`);
  gauge('diskGauge', 1 - disk.free_bytes / disk.total_bytes, disk.reserve_bytes / disk.total_bytes, disk.free_bytes < disk.reserve_bytes);
  set($('day'), `${plural(s.day.completed, 'file')} delivered${s.day.bytes ? `, ${size(s.day.bytes)}` : ''}`);
  set($('receipts'), [s.day.failed && `${s.day.failed} failed`, s.pending_receipts && `${plural(s.pending_receipts, 'receipt')} pending`]
    .filter(Boolean).join(', '));
  drawFailures(s.failed);
  if (!editingLimits) for (const input of $('limits').querySelectorAll('input')) input.value = s.limits[input.name];
}

function drawFailures(rows) {
  $('failures').hidden = !rows.length;
  set($('failCount'), plural(rows.length, 'failed job'));
  const text = JSON.stringify(rows.map((job) => [job.attempt_id, job.error]));
  if (text === failText) return;
  failText = text;
  $('failList').replaceChildren(...rows.map((job) => {
    const item = make('li'), about = make('div'), actions = make('div'), details = make('button', '', 'Details');
    about.append(make('strong', '', job.title), make('p', '', job.error || 'No reason was recorded.'));
    details.addEventListener('click', () => openJob(job.job_id));
    actions.append(details);
    if (job.kind === 'ordinary') {
      const retry = make('button', '', 'Retry');
      retry.addEventListener('click', () => act(retry, '/api/control/retry', { job_id: job.job_id },
        (reply) => reply.requeued ? 'TeleTyde queued the job again.' : reply.results[0].message));
      actions.append(retry);
    } else about.append(make('span', 'small', 'The Portal decides when to retry a migration.'));
    item.append(about, actions);
    return item;
  }));
}

async function drawHistory() {
  const query = new URLSearchParams(new FormData($('filters')));
  const { jobs } = await call(`/api/jobs?${query}`);
  const text = JSON.stringify(jobs.map((job) => [job.attempt_id, job.status, Math.round(job.updated_at / 30)])) + query;
  if (text === historyText) return;
  historyText = text;
  const focused = document.activeElement?.dataset?.attempt;
  $('history').replaceChildren(...jobs.map((job) => {
    const row = make('tr'), title = make('td'), open = make('button', '', job.title);
    open.dataset.attempt = job.attempt_id;
    open.addEventListener('click', () => openJob(job.job_id));
    title.append(open);
    row.append(title, make('td', { COMPLETED: 'done', FAILED: 'failed', STALE: 'failed' }[job.status] || '', stage(job.status)),
      make('td', 'num', size(job.bytes_total)), make('td', 'num', span(job.elapsed_seconds)), make('td', '', clock(job.updated_at)));
    return row;
  }));
  if (focused) $('history').querySelector(`[data-attempt="${CSS.escape(focused)}"]`)?.focus();
  const filtered = query.get('q') || query.get('state') !== 'all' || query.get('kind') !== 'all';
  $('historyEmpty').hidden = jobs.length > 0;
  document.querySelector('.table-box').hidden = !jobs.length;
  set($('historyEmpty'), filtered ? 'No job matches these filters.' : 'This worker has not run a job yet.');
}

async function openJob(id) {
  try {
    const { attempts } = await call(`/api/jobs/${encodeURIComponent(id)}`);
    set($('jobTitle'), attempts[0].title);
    $('attempts').replaceChildren(...attempts.map((job, index) => {
      const box = make('section', 'attempt'), facts = make('dl'), stages = make('ol', 'stages');
      box.append(make('h3', '', `Attempt ${attempts.length - index}: ${stage(job.status)}`));
      if (job.error) box.append(make('p', 'fault', job.error));
      const route = { streamed: 'One pass, never stored on this disk', staged: 'Staged on this disk first' }[job.route] || job.route;
      for (const [name, value] of [['Size', size(job.bytes_total)], ['Route', route], ['Duration', span(job.elapsed_seconds)],
        ['Destination', job.target], ['SHA-256', job.sha256], ['Portal source', job.portal_source_id],
        ['Original source', job.origin_source_id], ['Job ID', job.job_id], ['Attempt ID', job.attempt_id],
        ['Lease ends', job.lease_expires_at && clock(job.lease_expires_at)]]) {
        if (value) facts.append(make('dt', '', name), make('dd', '', String(value)));
      }
      for (const item of job.stages) stages.append(make('li', '', `${stage(item.stage)} ${new Date(item.at * 1000).toLocaleTimeString()}`));
      box.append(facts, stages);
      return box;
    }));
    if (!$('job').open) $('job').showModal();
  } catch (error) { toast(error.message); }
}

async function act(button, path, body, message) {
  button.disabled = true;
  try {
    const reply = await call(path, body);
    toast(message(reply));
    await refresh();
  } catch (error) { toast(error.message); }
  button.disabled = false;
}

async function refresh() {
  try {
    status = await call('/api/status');
    received = Date.now();
    draw(status);
    await drawHistory();
    document.body.classList.remove('stale');
    $('stale').hidden = true;
  } catch (error) {
    if (Date.now() - received < 3 * REFRESH && received) return;
    document.body.classList.add('stale');
    $('stale').hidden = false;
    set($('headline'), 'No answer from this worker');
    $('link').className = 'link bad';
    set($('linkText'), 'Connection unknown');
    set($('stale'), received ? `This page lost its connection to the worker. The values below are from ${new Date(received).toLocaleTimeString()}.`
      : 'This page cannot reach the worker yet. It keeps trying.');
  }
}

for (const button of document.querySelectorAll('[data-intake]')) {
  button.addEventListener('click', () => act(button, '/api/control/intake', { action: button.dataset.intake }, () => ({
    resume: 'New work is accepted again.', pause: 'New work is paused.', drain: 'Draining. Running jobs will finish.',
  }[button.dataset.intake])));
}
$('limits').addEventListener('focusin', () => { editingLimits = true; });
$('limits').addEventListener('submit', (event) => {
  event.preventDefault();
  const values = Object.fromEntries([...new FormData(event.target)].map(([name, value]) => [name, Number(value)]));
  act(event.submitter, '/api/control/limits', values, () => 'Capacity saved.').then(() => { editingLimits = false; });
});
$('filters').addEventListener('submit', (event) => event.preventDefault());
$('filters').addEventListener('input', () => { drawHistory().catch((error) => toast(error.message)); });
$('closeJob').addEventListener('click', () => $('job').close());
$('signOut').addEventListener('click', async () => {
  try { await call('/logout', {}); location.replace('/login'); } catch (error) { toast(error.message); }
});

(async function start() {
  try {
    const session = await call('/api/session');
    csrf = session.csrf;
    $('signOut').hidden = !session.can_sign_out;
  } catch { return void setTimeout(start, REFRESH); }
  while (true) {
    if (!document.hidden) await refresh();
    await new Promise((resolve) => setTimeout(resolve, REFRESH));
  }
})();
