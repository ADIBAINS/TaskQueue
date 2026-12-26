const find = (selector) => document.querySelector(selector);
const jobForm = find('#job-form');
const authForm = find('#auth-form');
const submitButton = find('#submit-button');
const refreshButton = find('#refresh');
const activityMessage = find('#activity-message');
const typeLabels = { email: 'Email', image: 'Image', data: 'Data' };

let token;
let unavailable = false;
let connecting = false;
let localSession = false;
let refreshing = false;
let sending = false;
let pendingSubmission;
let latestJob;
let renderedJobs;

const source = find('#source');
const preview = find('#preview');
const theme = jobForm.elements.color;
let bitmap;
let upload;
let installPrompt;
const install = find('#install');

window.addEventListener('beforeinstallprompt', (event) => {
  event.preventDefault();
  installPrompt = event;
  install.hidden = false;
});
install.onclick = async () => {
  install.hidden = true;
  await installPrompt.prompt();
  installPrompt = undefined;
};
if ('serviceWorker' in navigator) {
  navigator.serviceWorker.register('./sw.js').catch(() => {
    setMessage(find('#offline'), 'Offline access unavailable. Use HTTPS or localhost.');
  });
}

function paintPreview() {
  const ctx = preview.getContext('2d');
  ctx.fillStyle = jobForm.elements.type.value === 'kit' ? theme.value : '#e2e9fc';
  ctx.fillRect(0, 0, 144, 144);
  if (bitmap) {
    const ratio = 144 / Math.max(bitmap.width, bitmap.height);
    const w = bitmap.width * ratio,
      h = bitmap.height * ratio;
    ctx.drawImage(bitmap, (144 - w) / 2, (144 - h) / 2, w, h);
  } else {
    ctx.strokeStyle = jobForm.elements.type.value === 'kit' ? 'white' : '#254cdc';
    ctx.lineWidth = 6;
    ctx.lineJoin = ctx.lineCap = 'round';
    ctx.beginPath();
    ctx.moveTo(72, 89);
    ctx.lineTo(72, 38);
    ctx.moveTo(50, 60);
    ctx.lineTo(72, 38);
    ctx.lineTo(94, 60);
    ctx.moveTo(38, 88);
    ctx.lineTo(38, 108);
    ctx.lineTo(106, 108);
    ctx.lineTo(106, 88);
    ctx.stroke();
  }
}
theme.addEventListener('input', paintPreview);
source.addEventListener('change', async () => {
  upload = undefined;
  pendingSubmission = undefined;
  bitmap?.close();
  bitmap = undefined;
  const file = source.files[0];
  source.setCustomValidity('');
  if (!file) return;
  try {
    if (file.size > 8 * 1024 * 1024) throw new Error('Choose a file under 8 MB.');
    const decoded = await createImageBitmap(file);
    if (file !== source.files[0]) {
      decoded.close();
      return;
    }
    if (decoded.width * decoded.height > 32000000) {
      decoded.close();
      throw new Error('Choose an image under 32 megapixels.');
    }
    bitmap = decoded;
    setMessage(find('#form-message'), '');
  } catch (error) {
    if (file !== source.files[0]) return;
    source.setCustomValidity(
      error.name === 'InvalidStateError' ? 'Choose a valid image.' : error.message,
    );
    source.reportValidity();
  }
  paintPreview();
});

async function download(job, button) {
  button.disabled = true;
  setMessage(find('#download-error'), '');
  try {
    const file = await api(`/jobs/${job.id}/download`, {}, true);
    const link = document.createElement('a');
    link.href = URL.createObjectURL(file);
    const name = job.payload.appName || 'image';
    link.download = `${String(name).replace(/[^a-z0-9_-]/gi, '-')}-${job.id.slice(0, 8)}.${job.payload.format}`;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 60000);
  } catch (error) {
    setMessage(find('#download-error'), error.message, true);
  } finally {
    button.disabled = false;
  }
}

function setMessage(element, message, isError = false) {
  element.textContent = message;
  element.hidden = !message;
  element.toggleAttribute('data-error', isError);
}

function updateConnection() {
  const online = navigator.onLine && !unavailable;
  find('#connection-dot').toggleAttribute('data-connected', Boolean(token) && online);
  find('#connection-label').textContent = !online
    ? 'Offline'
    : token
      ? localSession
        ? 'Local session'
        : 'Connected'
      : 'Sign in';
  authForm.hidden = Boolean(token) || !online;
  submitButton.disabled = !token || sending || !online;
  find('#offline').hidden = online;
  refreshButton.disabled = !token || refreshing || !online;
}

async function getLocalToken() {
  const response = await fetch('./local-session', {
    method: 'POST',
    signal: AbortSignal.timeout(5000),
  });
  if (response.status >= 500) throw new Error('Gateway unavailable');
  if (!response.ok) return false;
  ({ token } = await response.json());
  localSession = true;
  return true;
}

async function api(path, options = {}, binary = false) {
  const headers = { Authorization: `Bearer ${token}`, ...(options.headers || {}) };
  let response;
  try {
    response = await fetch(path, { ...options, headers });
    unavailable = false;
  } catch (error) {
    unavailable = true;
    updateConnection();
    throw error;
  }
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
  if (response.ok && binary) return response.blob();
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

  const real = type === 'kit' || type === 'image';
  find('#upload').hidden = find('#upload').disabled = !real;
  find('#quality-label').hidden = jobForm.elements.quality.disabled =
    jobForm.elements.format.value === 'png';
  find('#file-label').textContent =
    source.files[0]?.name || (type === 'kit' ? 'Choose a logo' : 'Choose an image');
  find('#job-note').textContent = real
    ? 'Files available for 24 hours'
    : 'Simulated job · No external delivery';
  submitButton.textContent =
    type === 'kit' ? 'Build PWA kit' : real ? 'Resize image' : 'Submit demo job';
  paintPreview();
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
      payload[key] = ['width', 'height', 'limit', 'quality'].includes(key)
        ? Number(trimmed)
        : trimmed;
  }
  if (type === 'kit') payload.format = 'zip';
  return {
    type: type === 'kit' ? 'image' : type,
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
    const file = job.type === 'image' && job.payload?.uploadId;
    label.textContent = file
      ? job.payload.format === 'zip'
        ? job.payload.appName + ' · PWA kit'
        : 'Image · ' + String(job.payload.format).toUpperCase()
      : (typeLabels[job.type] ?? job.type);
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
    if (file && job.status === 'SUCCESS') {
      const button = document.createElement('button');
      button.className = 'download';
      button.textContent = 'Download';
      button.onclick = () => download(job, button);
      row.append(button);
    }
    if (file && job.status === 'DEAD') {
      const reason = document.createElement('small');
      reason.textContent = job.error_message || 'Processing failed. Check your source file.';
      row.append(reason);
    }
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
    if (payload.type === 'image') {
      const file = source.files[0];
      if (!file || !bitmap) throw new Error('Wait for the image preview before submitting.');
      const runAt = payload.scheduledAt ? Date.parse(payload.scheduledAt) : Date.now();
      if (runAt - Date.now() > 59 * 60000)
        throw new Error('Schedule uploaded images within 59 minutes.');
      if (upload?.file !== file || Math.max(runAt, Date.now()) - upload.time > 59 * 60000) {
        setMessage(find('#form-message'), 'Uploading image…');
        const { uploadId } = await api('/uploads', { method: 'POST', body: file });
        upload = { file, uploadId, time: Date.now() };
      }
      payload.payload.uploadId = upload.uploadId;
    }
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
    upload = undefined;
    latestJob = { ...job, status: job.status || (payload.scheduledAt ? 'SCHEDULED' : 'PENDING') };
    setMessage(
      find('#form-message'),
      `Job ${job.id.slice(0, 8)} submitted. See Recent jobs for updates.`,
    );
    if (matchMedia('(max-width:780px)').matches) find('.activity').scrollIntoView();
    await refreshJobs();
  } catch (error) {
    setMessage(find('#form-message'), error.message, true);
  } finally {
    sending = false;
    updateConnection();
  }
});

async function connect() {
  if (connecting) return;
  connecting = true;
  try {
    if (!token) await getLocalToken();
    unavailable = false;
    if (token) await refreshJobs();
    else setMessage(activityMessage, 'Connect to view recent jobs.');
  } catch {
    unavailable = true;
    setMessage(activityMessage, 'Waiting for TaskQueue…');
  } finally {
    connecting = false;
    updateConnection();
  }
}

window.addEventListener('offline', updateConnection);
window.addEventListener('online', connect);
refreshButton.addEventListener('click', refreshJobs);
updateFields();
await connect();
setInterval(() => {
  if (document.hidden || !navigator.onLine) return;
  if (unavailable) connect();
  else refreshJobs();
}, 3000);
