const find = (selector) => document.querySelector(selector);
const jobForm = find('#job-form');
const authForm = find('#auth-form');
const submitButton = find('#submit-button');
const refreshButton = find('#refresh');
const activityMessage = find('#activity-message');
const typeLabels = { email: 'Email', image: 'Image', data: 'Data' };
const statusLabels = {
  PENDING: 'Pending',
  QUEUED: 'Queued',
  RUNNING: 'Running',
  SCHEDULED: 'Scheduled',
  SUCCESS: 'Completed',
  FAILED: 'Retrying',
  DEAD: 'Failed',
  CANCELLED: 'Canceled',
};
const tools = {
  kit: [
    'Build a PWA kit',
    'Generate app icons, a manifest, and an offline fallback for your web app.',
    'Build PWA kit',
    'ZIP available for 24 hours',
  ],
  image: [
    'Resize an image',
    'Fit an image within your dimensions and convert it to another format.',
    'Resize image',
    'Image available for 24 hours',
  ],
  data: [
    'Clean a CSV',
    'Trim whitespace, catch rows with the wrong number of columns, and download a validation report.',
    'Clean CSV',
    'ZIP available for 24 hours',
  ],
  email: ['Send an email', 'Queue a plain-text email for SMTP delivery.', 'Queue email', ''],
};
const active = (job) => !['SUCCESS', 'DEAD', 'CANCELLED'].includes(job.status);
const fileType = (job) => {
  if (job.type === 'data' && job.payload?.operation === 'clean-csv') return 'zip';
  if (job.type === 'image' && job.payload?.uploadId) return job.payload.format;
};
const jobName = (job) => {
  if (job.type === 'data' && fileType(job)) return 'CSV cleanup';
  if (job.type === 'image' && fileType(job) === 'zip') return job.payload.appName + ' · PWA kit';
  if (job.type === 'image' && fileType(job)) return 'Image · ' + job.payload.format.toUpperCase();
  if (job.type === 'email' && job.payload?.delivery === 'smtp') return job.payload.subject;
  return (typeLabels[job.type] || job.type) + ' demo';
};

let token;
let unavailable = false;
let connecting = false;
let localSession = false;
let refreshing = false;
let sending = false;
let pendingSubmission;
let latestJob;
let renderedJobs;
let recentJobs = [];
let capabilities;

const source = find('#source');
const csvSource = find('#csv-source');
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
  if (!file) {
    updateFields();
    return;
  }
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
  updateFields();
});
csvSource.addEventListener('change', () => {
  const file = csvSource.files[0];
  csvSource.setCustomValidity(
    file && (!file.size || file.size > 2 * 1024 * 1024) ? 'Choose a nonempty CSV up to 2 MB.' : '',
  );
  updateFields();
});

async function download(job, button) {
  button.disabled = true;
  setMessage(find('#download-error'), '');
  try {
    const file = await api(`/jobs/${job.id}/download`, {}, true);
    const link = document.createElement('a');
    link.href = URL.createObjectURL(file);
    const name = job.payload.appName || (job.type === 'data' ? 'cleaned-csv' : 'image');
    link.download = `${String(name).replace(/[^a-z0-9_-]/gi, '-')}-${job.id.slice(0, 8)}.${fileType(job)}`;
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
  const needsMail = jobForm.elements.type.value === 'email' && !capabilities?.email;
  submitButton.disabled = !token || sending || !online || needsMail;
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
    find('#job-details').close();
    recentJobs = [];
    renderJobs();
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

  const image = type === 'kit' || type === 'image';
  find('#upload').hidden = find('#upload').disabled = !image;
  find('#quality-label').hidden = jobForm.elements.quality.disabled =
    jobForm.elements.format.value === 'png';
  find('#file-label').textContent =
    source.files[0]?.name || (type === 'kit' ? 'Choose a logo' : 'Choose an image');
  find('#csv-label').textContent = csvSource.files[0]?.name || 'Choose a CSV file';
  const [title, description, action, note] = tools[type];
  find('#tool-title').textContent = title;
  find('#tool-description').textContent = description;
  find('#job-note').textContent = note;
  submitButton.textContent = action;
  find('#schedule-note').textContent =
    type === 'email'
      ? 'Leave empty to send as soon as a worker is available.'
      : 'Uploaded files can be scheduled up to 59 minutes ahead.';
  find('#email-note').textContent = capabilities?.localInbox
    ? 'Messages are captured in the test inbox. Use any test address.'
    : capabilities?.email
      ? 'The configured SMTP server will deliver this message.'
      : 'Start with ./tq studio for a local test inbox, or configure SMTP on the server.';
  find('#inbox').hidden = !capabilities?.localInbox;
  paintPreview();
  updateConnection();
}

jobForm.addEventListener('change', (event) => {
  if (event.target.name === 'type') setMessage(find('#form-message'), '');
  updateFields();
});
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
  if (type === 'email') payload.delivery = 'smtp';
  if (type === 'data') {
    payload.operation = 'clean-csv';
    payload.delimiter = values.delimiter === 'tab' ? '\t' : values.delimiter;
    payload.deduplicate = values.deduplicate === 'on';
  }
  return {
    type: type === 'kit' ? 'image' : type,
    priority: Number(priority),
    maxRetries: Number(maxRetries),
    payload,
    ...(scheduledAt && { scheduledAt: new Date(scheduledAt).toISOString() }),
  };
}

const dialog = find('#job-details');
const date = (value) => (value ? new Date(value).toLocaleString() : '—');

function showDetails(job) {
  const { id, status, priority } = job;
  find('#detail-title').textContent = jobName(job);
  const fields = {
    'Job ID': id,
    Status: statusLabels[status] || status,
    Priority: priority,
    Retries: `${job.retryCount ?? job.retry_count ?? 0} / ${job.maxRetries ?? job.max_retries ?? 3}`,
    Submitted: date(job.createdAt ?? job.created_at),
    Scheduled: date(job.scheduledAt ?? job.scheduled_at),
    Started: date(job.startedAt ?? job.started_at),
    Finished: date(job.completedAt ?? job.completed_at ?? job.failedAt ?? job.failed_at),
  };
  const error = job.errorMessage ?? job.error_message;
  if (error) fields['Last error'] = error;
  find('#detail-fields').replaceChildren(
    ...Object.entries(fields).flatMap(([label, value]) => {
      const term = document.createElement('dt');
      const detail = document.createElement('dd');
      term.textContent = label;
      detail.textContent = value;
      return [term, detail];
    }),
  );
  const copy = find('#copy-id');
  copy.textContent = 'Copy job ID';
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(id);
      copy.textContent = 'Copied';
    } catch {
      copy.textContent = 'Copy the ID from the details above';
    }
  };
  dialog.showModal();
}

function renderJobs() {
  const type = find('#filter-type').value;
  const status = find('#filter-status').value;
  const jobs = recentJobs.filter(
    (job) =>
      (!type || type === job.type) &&
      (!status || (status === 'active' ? active(job) : status === job.status)),
  );
  find('#active-count').textContent = token ? recentJobs.filter(active).length : '—';
  find('#complete-count').textContent = token
    ? recentJobs.filter((job) => job.status === 'SUCCESS').length
    : '—';
  find('#failed-count').textContent = token
    ? recentJobs.filter((job) => job.status === 'DEAD').length
    : '—';
  if (token) {
    setMessage(
      activityMessage,
      jobs.length
        ? ''
        : recentJobs.length
          ? 'No jobs match these filters.'
          : 'Submitted jobs will appear here.',
    );
  }
  const signature = JSON.stringify(
    jobs.map((job) => [job.id, job.status, job.retryCount ?? job.retry_count, jobName(job)]),
  );
  if (signature === renderedJobs) return;
  renderedJobs = signature;
  const list = find('#job-list');
  list.replaceChildren();
  for (const job of jobs) {
    const row = document.createElement('li');
    const identity = document.createElement('div');
    const label = document.createElement('button');
    label.className = 'job-id';
    label.type = 'button';
    label.textContent = jobName(job);
    label.onclick = () => showDetails(job);
    const meta = document.createElement('small');
    meta.className = 'job-meta';
    meta.textContent = `${job.id.slice(0, 8)} · ${date(job.createdAt ?? job.created_at)}`;
    identity.append(label, meta);
    const status = document.createElement('span');
    status.className = 'job-status';
    status.dataset.status = job.status;
    status.textContent = statusLabels[job.status] || job.status;
    row.append(identity, status);
    if (fileType(job) && job.status === 'SUCCESS') {
      const button = document.createElement('button');
      button.className = 'download';
      button.type = 'button';
      button.textContent = 'Download';
      button.setAttribute('aria-label', 'Download ' + jobName(job));
      button.onclick = () => download(job, button);
      row.append(button);
    }
    list.append(row);
  }
}
find('#filter-type').addEventListener('change', renderJobs);
find('#filter-status').addEventListener('change', renderJobs);

async function refreshJobs() {
  if (!token || refreshing) return;
  refreshing = true;
  updateConnection();
  try {
    const { jobs } = await api('/jobs?limit=30');
    // Bridge the delay before the submitted job reaches the database.
    if (latestJob) {
      if (jobs.some((job) => job.id === latestJob.id)) latestJob = undefined;
      else jobs.unshift(latestJob);
    }
    recentJobs = jobs.slice(0, 30);
    renderJobs();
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
      recentJobs = [latestJob];
      renderJobs();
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
  if (submitButton.disabled) return;
  sending = true;
  updateConnection();
  setMessage(find('#form-message'), '');
  try {
    const payload = submission();
    if (payload.type !== 'email') {
      const isCsv = payload.type === 'data';
      const file = isCsv ? csvSource.files[0] : source.files[0];
      if (!file) throw new Error('Choose a source file.');
      if (!isCsv && !bitmap) throw new Error('Wait for the image preview before submitting.');
      const runAt = payload.scheduledAt ? Date.parse(payload.scheduledAt) : Date.now();
      if (runAt - Date.now() > 59 * 60000)
        throw new Error('Schedule uploaded files within 59 minutes.');
      if (upload?.file !== file || Math.max(runAt, Date.now()) - upload.time > 59 * 60000) {
        setMessage(find('#form-message'), 'Uploading file…');
        const { uploadId } = await api(isCsv ? '/uploads/csv' : '/uploads', {
          method: 'POST',
          body: file,
          ...(isCsv && { headers: { 'Content-Type': 'text/csv' } }),
        });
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
    if (!capabilities) {
      const response = await fetch('./capabilities', { signal: AbortSignal.timeout(5000) });
      capabilities = response.ok ? await response.json() : {};
      updateFields();
    }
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
