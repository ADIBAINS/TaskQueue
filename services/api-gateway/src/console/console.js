const find = (selector) => document.querySelector(selector);
const jobForm = find('#job-form');
const authForm = find('#auth-form');
const submitButton = find('#submit-button');
const refreshButton = find('#refresh');
const activityMessage = find('#activity-message');
const typeLabels = { email: 'Email', image: 'Image', data: 'Data' };

let token;
let localSession = false;
let refreshing = false;
let sending = false;
let pendingSubmission;
let latestJob;
let renderedJobs;

function setMessage(element, message, isError = false) {
  element.textContent = message;
  element.hidden = !message;
  element.toggleAttribute('data-error', isError);
}

function updateConnection() {
  find('#connection-dot').toggleAttribute('data-connected', Boolean(token));
  find('#connection-label').textContent = token
    ? localSession
      ? 'Local session'
      : 'Connected'
    : 'Sign in';
  authForm.hidden = Boolean(token);
  submitButton.disabled = !token || sending;
  refreshButton.disabled = !token || refreshing;
}

async function getLocalToken() {
  const response = await fetch('./local-session', { method: 'POST' });
  if (!response.ok) return false;
  ({ token } = await response.json());
  localSession = true;
  return true;
}

async function api(path, options = {}) {
  const headers = { Authorization: `Bearer ${token}`, ...(options.headers || {}) };
  let response = await fetch(path, { ...options, headers });
  if (response.status === 401 && localSession && (await getLocalToken())) {
    headers.Authorization = `Bearer ${token}`;
    response = await fetch(path, { ...options, headers });
  }

  const error = new Error(`Request failed (HTTP ${response.status}).`);
  error.status = response.status;
  if (response.status === 401) {
    token = undefined;
    localSession = false;
    latestJob = undefined;
    renderJobs([]);
    updateConnection();
    setMessage(find('#auth-message'), 'Enter a valid API access token.');
    throw error;
  }
  const data = await response.json().catch(() => null);
  if (!response.ok) {
    error.message = data?.error || error.message;
    throw error;
  }
  if (!data) throw new Error('TaskQueue returned an empty response.');
  return data;
}

function updateFields() {
  const type = jobForm.elements.type.value;
  for (const fieldset of jobForm.querySelectorAll('[data-type]')) {
    fieldset.hidden = fieldset.dataset.type !== type;
    fieldset.disabled = fieldset.hidden;
  }

  const operation = jobForm.elements.operation.value;
  const visible = {
    dataset: ['aggregate', 'transform'].includes(operation),
    query: operation === 'transform',
    limit: operation === 'export',
  };
  for (const [name, show] of Object.entries(visible)) {
    find(`#${name}-label`).hidden = !show;
    jobForm.elements[name].disabled = !show;
    jobForm.elements[name].required = show && name !== 'limit';
  }
}

jobForm.addEventListener('change', updateFields);
jobForm.addEventListener(
  'invalid',
  (event) => {
    const details = event.target.closest('details');
    if (details) details.open = true;
  },
  true,
);

function submission() {
  const { type, priority, maxRetries, scheduledAt, ...values } = Object.fromEntries(
    new FormData(jobForm),
  );
  const payload = {};
  for (const [key, value] of Object.entries(values)) {
    const trimmed = value.trim();
    if (trimmed)
      payload[key] = ['width', 'height', 'limit'].includes(key) ? Number(trimmed) : trimmed;
  }
  return {
    type,
    priority: Number(priority),
    maxRetries: Number(maxRetries),
    payload,
    ...(scheduledAt && { scheduledAt: new Date(scheduledAt).toISOString() }),
  };
}

function renderJobs(jobs) {
  const signature = JSON.stringify(
    jobs.map(({ id, type, status, createdAt, created_at }) => [
      id,
      type,
      status,
      createdAt ?? created_at,
    ]),
  );
  if (signature === renderedJobs) return;
  renderedJobs = signature;
  const list = find('#job-list');
  list.replaceChildren();
  for (const job of jobs) {
    const row = document.createElement('li');
    const identity = document.createElement('div');
    const label = document.createElement('span');
    label.className = 'job-type-label';
    label.textContent = typeLabels[job.type] ?? job.type;
    const meta = document.createElement('div');
    meta.className = 'job-meta';
    const id = document.createElement('button');
    id.className = 'job-id';
    id.type = 'button';
    id.textContent = job.id.slice(0, 8);
    id.title = `Copy job ID ${job.id}`;
    id.setAttribute('aria-label', id.title);
    id.addEventListener('click', async () => {
      try {
        await navigator.clipboard.writeText(job.id);
        setMessage(find('#form-message'), `Copied job ID ${job.id}`);
      } catch {
        setMessage(find('#form-message'), `Job ID ${job.id}`);
      }
    });
    const time = document.createElement('small');
    const createdAt = job.createdAt ?? job.created_at;
    if (createdAt) {
      time.textContent = new Date(createdAt).toLocaleTimeString([], {
        hour: '2-digit',
        minute: '2-digit',
      });
    }
    meta.append(id, time);
    identity.append(label, meta);
    const status = document.createElement('span');
    status.className = 'job-status';
    status.dataset.status = job.status;
    status.textContent = job.status;
    row.append(identity, status);
    list.append(row);
  }
}

async function refreshJobs() {
  if (!token || refreshing) return;
  refreshing = true;
  updateConnection();
  try {
    const { jobs } = await api('/jobs?limit=10');
    // Bridge the delay before the submitted job reaches the database.
    if (latestJob) {
      if (jobs.some((job) => job.id === latestJob.id)) latestJob = undefined;
      else jobs.unshift(latestJob);
    }
    renderJobs(jobs.slice(0, 10));
    setMessage(activityMessage, jobs.length ? '' : 'Submitted jobs will appear here.');
  } catch (error) {
    if (latestJob && error.status === 501) {
      const submitted = latestJob;
      try {
        const { job } = await api(`/jobs/${submitted.id}`);
        if (latestJob === submitted) latestJob = job;
      } catch (lookupError) {
        if (lookupError.status !== 404) {
          setMessage(activityMessage, lookupError.message);
          return;
        }
      }
      if (!latestJob) return;
      renderJobs([latestJob]);
      setMessage(activityMessage, 'Showing the latest submission from this page.');
    } else {
      setMessage(activityMessage, error.message);
    }
  } finally {
    refreshing = false;
    updateConnection();
  }
}

authForm.addEventListener('submit', (event) => {
  event.preventDefault();
  const input = find('#token');
  token = input.value.trim().replace(/^Bearer\s+/i, '');
  input.value = '';
  updateConnection();
  refreshJobs();
});

jobForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  if (!token || sending) return;
  sending = true;
  updateConnection();
  setMessage(find('#form-message'), '');
  try {
    const payload = submission();
    const draft = JSON.stringify(payload);
    if (draft !== pendingSubmission?.draft) {
      pendingSubmission = { draft, key: crypto.randomUUID() };
    }
    const { job } = await api('/jobs', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...payload, idempotencyKey: pendingSubmission.key }),
    });
    pendingSubmission = undefined;
    latestJob = { ...job, status: job.status || (payload.scheduledAt ? 'SCHEDULED' : 'PENDING') };
    setMessage(find('#form-message'), `Job submitted. ID ${job.id}`);
    await refreshJobs();
  } catch (error) {
    setMessage(find('#form-message'), error.message, true);
  } finally {
    sending = false;
    updateConnection();
  }
});

refreshButton.addEventListener('click', refreshJobs);
updateFields();
try {
  await getLocalToken();
} catch {
  setMessage(find('#auth-message'), 'Could not reach TaskQueue. Reconnect to try again.');
}
updateConnection();
if (token) refreshJobs();
else setMessage(activityMessage, 'Connect to view recent jobs.');
setInterval(() => {
  if (!document.hidden) refreshJobs();
}, 5000);
