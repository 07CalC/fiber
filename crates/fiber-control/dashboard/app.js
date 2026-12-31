(function () {
  'use strict';

  var POLL_INTERVAL_MS = 2000;
  var POLL_MAX_MS = 180000;
  var POLL_MAX_ATTEMPTS = 90;
  var STAGES = ['queued', 'preparing', 'migrating', 'activating', 'active'];

  var DEPLOYMENT_STATES = {
    queued: {
      label: 'Queued',
      summary: 'The deployment was accepted and is waiting for the runner.'
    },
    preparing: {
      label: 'Preparing',
      summary: 'Validating the release and preparing workflow candidates.'
    },
    migrating: {
      label: 'Migrating',
      summary: 'Applying pending database migrations.'
    },
    activating: {
      label: 'Activating',
      summary: 'Switching the namespace to the new release.'
    },
    active: {
      label: 'Active',
      summary: 'The release is active and serving traffic.'
    },
    failed: {
      label: 'Failed',
      summary: 'The deployment did not complete.'
    }
  };

  function $(id) {
    return document.getElementById(id);
  }

  var state = {
    token: null,
    me: null,
    activeTab: 'deploy',
    bundle: null,
    bundleReadId: 0,
    planBusy: false,
    deployBusy: false,
    pendingDeploy: null,
    currentDeploymentId: null,
    currentDeployment: null,
    pollTimer: null,
    pollGeneration: 0,
    pollAttempts: 0,
    pollDeadline: 0,
    refreshBusy: false,
    lookupBusy: false,
    historyRequestId: 0,
    historyBusy: false,
    usersRequestId: 0,
    keysRequestId: 0,
    users: [],
    keys: [],
    usersLoaded: false,
    keysLoaded: false,
    userBusy: false,
    keyBusy: false
  };

  /* ---------- Small helpers ---------- */

  function asText(value, fallback) {
    if (value === null || value === undefined) {
      return fallback === undefined ? '' : fallback;
    }
    if (typeof value === 'string') {
      return value;
    }
    if (typeof value === 'number' || typeof value === 'boolean') {
      return String(value);
    }
    try {
      var json = JSON.stringify(value);
      return json === undefined ? (fallback === undefined ? '' : fallback) : json;
    } catch (error) {
      return fallback === undefined ? '' : fallback;
    }
  }

  function setHidden(element, hidden) {
    if (element) {
      element.hidden = hidden;
    }
  }

  function setInlineStatus(element, message, kind) {
    if (!element) {
      return;
    }
    element.textContent = message || '';
    element.classList.toggle('inline-status--error', kind === 'error');
    element.classList.toggle('inline-status--ok', kind === 'ok');
  }

  function setNotice(message, kind) {
    var notice = $('notice');
    if (!message) {
      notice.hidden = true;
      notice.textContent = '';
      notice.className = 'notice';
      notice.setAttribute('role', 'status');
      return;
    }
    var type = kind === 'error' || kind === 'success' ? kind : 'info';
    notice.hidden = false;
    notice.className = 'notice notice--' + type;
    notice.setAttribute('role', type === 'error' ? 'alert' : 'status');
    notice.textContent = message;
  }

  function formatBytes(bytes) {
    if (typeof bytes !== 'number' || !isFinite(bytes) || bytes < 0) {
      return '';
    }
    if (bytes < 1024) {
      return bytes + ' B';
    }
    if (bytes < 1024 * 1024) {
      return (bytes / 1024).toFixed(1) + ' KB';
    }
    return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
  }

  function formatTimestamp(value) {
    if (value === null || value === undefined || value === '') {
      return '\u2014';
    }
    var text = asText(value);
    var date = new Date(typeof value === 'number' ? value : text);
    if (isNaN(date.getTime())) {
      return text;
    }
    try {
      return new Intl.DateTimeFormat(undefined, {
        dateStyle: 'medium',
        timeStyle: 'medium'
      }).format(date);
    } catch (error) {
      return date.toLocaleString();
    }
  }

  function formatClock(date) {
    try {
      return new Intl.DateTimeFormat(undefined, {
        dateStyle: 'medium',
        timeStyle: 'medium'
      }).format(date);
    } catch (error) {
      return date.toLocaleString();
    }
  }

  function randomUuid() {
    if (window.crypto && typeof window.crypto.randomUUID === 'function') {
      return window.crypto.randomUUID();
    }
    var bytes = new Uint8Array(16);
    if (window.crypto && typeof window.crypto.getRandomValues === 'function') {
      window.crypto.getRandomValues(bytes);
    } else {
      for (var i = 0; i < bytes.length; i += 1) {
        bytes[i] = Math.floor(Math.random() * 256);
      }
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    var hex = [];
    for (var j = 0; j < bytes.length; j += 1) {
      hex.push((bytes[j] + 0x100).toString(16).slice(1));
    }
    return (
      hex.slice(0, 4).join('') + '-' +
      hex.slice(4, 6).join('') + '-' +
      hex.slice(6, 8).join('') + '-' +
      hex.slice(8, 10).join('') + '-' +
      hex.slice(10, 16).join('')
    );
  }

  function isAdmin() {
    return !!(state.me && state.me.role === 'admin');
  }

  function isTerminalState(deploymentState) {
    return deploymentState === 'active' || deploymentState === 'failed';
  }

  /* ---------- API ---------- */

  function errorMessage(data, rawText, status) {
    if (data && typeof data === 'object') {
      if (typeof data.error === 'string' && data.error.trim()) {
        return data.error.trim();
      }
      if (data.error && typeof data.error === 'object' && typeof data.error.message === 'string') {
        return data.error.message.trim();
      }
      if (typeof data.message === 'string' && data.message.trim()) {
        return data.message.trim();
      }
    }
    var trimmed = (rawText || '').trim();
    if (trimmed && trimmed.length <= 300 && trimmed.charAt(0) !== '<') {
      return trimmed;
    }
    return 'Request failed with status ' + status + '.';
  }

  async function api(method, path, options) {
    var opts = options || {};
    var headers = new Headers(opts.headers || {});
    var useAuth = opts.auth !== false;
    if (useAuth && state.token) {
      headers.set('Authorization', 'Bearer ' + state.token);
    }
    if (opts.body !== undefined && !headers.has('Content-Type')) {
      headers.set('Content-Type', 'application/json');
    }
    var init = {
      method: method,
      headers: headers,
      credentials: 'omit',
      cache: 'no-store'
    };
    if (opts.body !== undefined) {
      init.body = opts.body;
    }
    var timer = null;
    var timedOut = false;
    if (typeof AbortController === 'function') {
      var controller = new AbortController();
      init.signal = controller.signal;
      var timeoutMs = typeof opts.timeoutMs === 'number' && opts.timeoutMs > 0 ? opts.timeoutMs : 120000;
      timer = window.setTimeout(function () {
        timedOut = true;
        controller.abort();
      }, timeoutMs);
    }
    var response;
    var rawText;
    try {
      response = await fetch(path, init);
      rawText = await response.text();
    } catch (error) {
      if (timedOut) {
        var timeout = new Error('The Fiber host did not respond in time. Try again.');
        timeout.timeout = true;
        throw timeout;
      }
      var network = new Error('Could not reach the Fiber host. Check that it is running and try again.');
      network.network = true;
      throw network;
    } finally {
      if (timer !== null) {
        window.clearTimeout(timer);
      }
    }
    var data = null;
    if (rawText) {
      try {
        data = JSON.parse(rawText);
      } catch (error) {
        data = null;
      }
    }
    if (!response.ok) {
      if (response.status === 401 && useAuth) {
        handleUnauthorized();
      }
      var failure = new Error(errorMessage(data, rawText, response.status));
      failure.status = response.status;
      failure.data = data;
      throw failure;
    }
    if (!rawText) {
      return null;
    }
    if (data === null) {
      var contentType = response.headers.get('Content-Type') || '';
      if (contentType.indexOf('application/json') !== -1 || rawText.trim().charAt(0) === '{' || rawText.trim().charAt(0) === '[') {
        var invalid = new Error('The host returned an unreadable JSON response.');
        invalid.status = response.status;
        throw invalid;
      }
      return rawText;
    }
    return data;
  }

  /* ---------- Auth & session ---------- */

  function normalizeMe(raw) {
    if (!raw || typeof raw !== 'object' || raw.id === null || raw.id === undefined) {
      throw new Error('The host returned an unexpected identity response.');
    }
    var role = asText(raw.role);
    if (role !== 'admin' && role !== 'deployer') {
      throw new Error('The host returned an unrecognized account role.');
    }
    var namespace = raw.namespace === null || raw.namespace === undefined ? null : asText(raw.namespace);
    return {
      id: asText(raw.id),
      name: asText(raw.name, 'Unnamed operator') || 'Unnamed operator',
      role: role,
      namespace: namespace
    };
  }

  function updateSessionUi() {
    var me = state.me;
    if (!me) {
      return;
    }
    $('me-name').textContent = me.name;
    $('me-role').textContent = me.role === 'admin' ? 'Admin' : 'Deployer';
    $('me-scope').textContent = me.role === 'admin'
      ? 'All namespaces'
      : 'Namespace: ' + (me.namespace || 'unassigned');
  }

  function applyRoleToHistoryFilter() {
    var input = $('history-namespace');
    var clearButton = $('history-clear');
    var note = $('history-scope-note');
    if (!state.me) {
      return;
    }
    if (state.me.role === 'admin') {
      input.readOnly = false;
      input.placeholder = 'All namespaces';
      clearButton.disabled = false;
      note.hidden = true;
      note.textContent = '';
    } else {
      input.readOnly = true;
      input.value = state.me.namespace || '';
      input.placeholder = state.me.namespace ? '' : 'No namespace assigned';
      clearButton.disabled = true;
      note.hidden = false;
      note.textContent = state.me.namespace
        ? 'Deployer accounts see releases for namespace "' + state.me.namespace + '" only.'
        : 'This deployer account has no namespace assigned.';
    }
  }

  function clearTokenPanel() {
    var panel = $('token-panel');
    var input = $('token-value');
    var copyStatus = $('token-copy-status');
    if (panel) {
      panel.hidden = true;
    }
    if (input) {
      input.value = '';
    }
    if ($('token-user')) {
      $('token-user').textContent = '';
    }
    if (copyStatus) {
      copyStatus.textContent = '';
    }
  }

  function stopPolling(note, kind) {
    if (state.pollTimer !== null) {
      window.clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
    state.pollGeneration += 1;
    state.pollDeadline = 0;
    if (note !== undefined) {
      setInlineStatus($('poll-note'), note, kind);
    }
  }

  function resetWorkspaceState() {
    stopPolling('');
    state.bundle = null;
    state.bundleReadId += 1;
    state.planBusy = false;
    state.deployBusy = false;
    state.pendingDeploy = null;
    state.currentDeploymentId = null;
    state.currentDeployment = null;
    state.refreshBusy = false;
    state.lookupBusy = false;
    state.historyRequestId += 1;
    state.historyBusy = false;
    state.usersRequestId += 1;
    state.keysRequestId += 1;
    state.users = [];
    state.keys = [];
    state.usersLoaded = false;
    state.keysLoaded = false;
    state.userBusy = false;
    state.keyBusy = false;

    $('deploy-form').reset();
    $('lookup-form').reset();
    $('history-form').reset();
    $('user-form').reset();
    $('key-form').reset();
    syncUserNamespaceField();
    $('bundle-meta').hidden = true;
    $('bundle-meta').textContent = '';
    setInlineStatus($('deploy-busy'), '');
    setHidden($('plan-result'), true);
    setHidden($('plan-empty'), false);
    $('plan-output').textContent = '';
    setInlineStatus($('poll-note'), '');
    setInlineStatus($('lookup-status'), '');
    setHidden($('deployment-detail'), true);
    renderDeploymentPlaceholder(
      'No deployment selected.',
      'Start a deployment above, or load one by ID below, to follow its progress.'
    );
    renderHistory([], false);
    setInlineStatus($('history-status'), '');
    renderUsers();
    setInlineStatus($('users-status'), '');
    renderKeys();
    setInlineStatus($('keys-status'), '');
    clearTokenPanel();
    updateDeployControls();
    updateRefreshButton();
    updateLookupControls();
  }

  function signOut(options) {
    var expired = !!(options && options.expired);
    state.token = null;
    state.me = null;
    state.activeTab = 'deploy';
    resetWorkspaceState();
    $('api-key').value = '';
    $('auth-form').reset();
    setAuthBusy(false);
    $('session-bar').hidden = true;
    $('app-view').hidden = true;
    $('tab-admin').hidden = true;
    $('auth-view').hidden = false;
    setNotice(expired ? 'Your session ended. Sign in again with an API key.' : 'Signed out. The API key was cleared from this page.', expired ? 'info' : 'success');
    $('api-key').focus();
  }

  function handleUnauthorized() {
    if (!state.token) {
      return;
    }
    signOut({ expired: true });
  }

  function setAuthBusy(busy) {
    $('auth-submit').disabled = busy;
    $('auth-submit').textContent = busy ? 'Signing in\u2026' : 'Sign in';
    $('api-key').disabled = busy;
  }

  function enterApp(me) {
    state.me = me;
    updateSessionUi();
    applyRoleToHistoryFilter();
    $('auth-view').hidden = true;
    $('app-view').hidden = false;
    $('session-bar').hidden = false;
    $('tab-admin').hidden = !isAdmin();
    switchTab('deploy', { focus: false });
    resetBundleSelection();
    loadHistory({ announce: false });
    if (isAdmin()) {
      loadAdmin({ announce: false });
    }
  }

  function handleAuthSubmit(event) {
    event.preventDefault();
    if ($('auth-submit').disabled) {
      return;
    }
    var input = $('api-key');
    var key = input.value.trim();
    input.value = '';
    if (!key) {
      setNotice('Enter an API key to continue.', 'error');
      input.focus();
      return;
    }
    setAuthBusy(true);
    setNotice('', 'info');
    api('GET', '/api/v1/me', {
      auth: false,
      headers: { Authorization: 'Bearer ' + key }
    }).then(function (raw) {
      var me = normalizeMe(raw);
      state.token = key;
      state.me = me;
      setNotice('', 'info');
      setAuthBusy(false);
      enterApp(me);
    }).catch(function (error) {
      state.token = null;
      state.me = null;
      setAuthBusy(false);
      input.focus();
      if (error && error.status === 401) {
        setNotice('That API key was not accepted. Check the key and try again.', 'error');
      } else if (error && error.status === 403) {
        setNotice('That API key is not permitted to use this dashboard.', 'error');
      } else {
        setNotice((error && error.message) || 'Sign in failed.', 'error');
      }
    });
  }

  /* ---------- Tabs ---------- */

  function visibleTabs() {
    return Array.prototype.slice.call(document.querySelectorAll('.tab')).filter(function (tab) {
      return !tab.hidden;
    });
  }

  function switchTab(name, options) {
    if (name === 'admin' && !isAdmin()) {
      name = 'deploy';
    }
    var tabs = visibleTabs();
    var target = null;
    tabs.forEach(function (tab) {
      var selected = tab.getAttribute('data-tab') === name;
      tab.setAttribute('aria-selected', selected ? 'true' : 'false');
      tab.tabIndex = selected ? 0 : -1;
      if (selected) {
        target = tab;
      }
    });
    if (!target) {
      name = 'deploy';
      target = $('tab-deploy');
      target.setAttribute('aria-selected', 'true');
      target.tabIndex = 0;
    }
    state.activeTab = name;
    ['deploy', 'history', 'admin'].forEach(function (panelName) {
      $('panel-' + panelName).hidden = panelName !== name;
    });
    if (options && options.focus) {
      target.focus();
    }
    if (state.me) {
      if (name === 'history') {
        loadHistory({ announce: false });
      } else if (name === 'admin' && isAdmin()) {
        loadAdmin({ announce: false });
      }
    }
  }

  /* ---------- Deploy: bundle & plan ---------- */

  function updateDeployControls() {
    var busy = state.planBusy || state.deployBusy;
    var hasBundle = !!state.bundle;
    $('bundle-file').disabled = busy;
    $('plan-button').disabled = !hasBundle || busy;
    $('deploy-button').disabled = !hasBundle || busy;
    $('plan-button').textContent = state.planBusy ? 'Building plan\u2026' : 'Preview plan';
    $('deploy-button').textContent = state.deployBusy ? 'Starting deployment\u2026' : 'Deploy release';
  }

  function hidePlan() {
    $('plan-empty').hidden = false;
    $('plan-result').hidden = true;
    $('plan-output').textContent = '';
  }

  function resetBundleSelection() {
    state.bundle = null;
    state.pendingDeploy = null;
    state.bundleReadId += 1;
    $('bundle-file').value = '';
    $('bundle-meta').hidden = true;
    $('bundle-meta').textContent = '';
    hidePlan();
    updateDeployControls();
  }

  async function handleBundleChange() {
    var input = $('bundle-file');
    var file = input.files && input.files.length > 0 ? input.files[0] : null;
    state.bundle = null;
    state.pendingDeploy = null;
    state.bundleReadId += 1;
    var readId = state.bundleReadId;
    hidePlan();
    setInlineStatus($('deploy-busy'), '');
    $('bundle-meta').hidden = true;
    $('bundle-meta').textContent = '';
    updateDeployControls();
    if (!file) {
      return;
    }
    $('bundle-meta').hidden = false;
    $('bundle-meta').textContent = 'Reading ' + (file.name || 'bundle') + '\u2026';
    try {
      var text = await file.text();
      if (readId !== state.bundleReadId) {
        return;
      }
      if (!text.trim()) {
        throw new Error('The selected bundle is empty.');
      }
      try {
        JSON.parse(text.replace(/^\uFEFF/, ''));
      } catch (parseError) {
        throw new Error('That file is not valid JSON. Choose an unmodified bundle generated by fiber deploy bundle.');
      }
      state.bundle = {
        name: file.name || 'bundle.json',
        size: typeof file.size === 'number' ? file.size : text.length,
        text: text
      };
      $('bundle-meta').textContent = state.bundle.name + ' \u00b7 ' + formatBytes(state.bundle.size) + ' \u00b7 JSON bundle ready';
      setInlineStatus($('deploy-busy'), 'Bundle ready. Preview the plan or deploy the release.');
    } catch (error) {
      if (readId !== state.bundleReadId) {
        return;
      }
      state.bundle = null;
      input.value = '';
      $('bundle-meta').hidden = true;
      $('bundle-meta').textContent = '';
      setInlineStatus($('deploy-busy'), (error && error.message) || 'Could not read the bundle file.', 'error');
    } finally {
      if (readId === state.bundleReadId) {
        updateDeployControls();
      }
    }
  }

  async function previewPlan() {
    var bundle = state.bundle;
    if (!bundle) {
      setInlineStatus($('deploy-busy'), 'Choose a bundle file first.', 'error');
      $('bundle-file').focus();
      return;
    }
    if (state.planBusy || state.deployBusy) {
      return;
    }
    state.planBusy = true;
    updateDeployControls();
    setInlineStatus($('deploy-busy'), 'Building plan\u2026');
    try {
      var result = await api('POST', '/api/v1/plan', { body: bundle.text });
      if (state.bundle !== bundle) {
        return;
      }
      if (!result || typeof result !== 'object' || typeof result.plan !== 'string') {
        throw new Error('The host returned an unexpected plan response.');
      }
      $('plan-output').textContent = result.plan || 'No changes.';
      $('plan-empty').hidden = true;
      $('plan-result').hidden = false;
      setInlineStatus($('deploy-busy'), 'Plan ready. Review it, then choose Deploy release when you are ready.');
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      if (state.bundle !== bundle) {
        return;
      }
      setInlineStatus($('deploy-busy'), 'Plan failed: ' + ((error && error.message) || 'unknown error'), 'error');
    } finally {
      if (state.bundle === bundle) {
        state.planBusy = false;
        updateDeployControls();
      }
    }
  }

  async function startDeployment(event) {
    if (event) {
      event.preventDefault();
    }
    var bundle = state.bundle;
    if (!bundle) {
      setInlineStatus($('deploy-busy'), 'Choose a bundle file first.', 'error');
      $('bundle-file').focus();
      return;
    }
    if (state.planBusy || state.deployBusy) {
      return;
    }
    var attempt = state.pendingDeploy;
    if (!attempt || attempt.bundle !== bundle) {
      attempt = { bundle: bundle, key: randomUuid() };
      state.pendingDeploy = attempt;
    }
    state.deployBusy = true;
    updateDeployControls();
    setInlineStatus($('deploy-busy'), 'Starting deployment\u2026');
    try {
      var raw = await api('POST', '/api/v1/deployments', {
        body: bundle.text,
        headers: { 'Idempotency-Key': attempt.key }
      });
      var normalized = normalizeDeployment(raw);
      if (state.pendingDeploy === attempt) {
        state.pendingDeploy = null;
      }
      if (state.bundle === bundle) {
        resetBundleSelection();
      }
      $('lookup-id').value = '';
      applyDeployment(normalized);
      var key = normalized.state.toLowerCase();
      if (isTerminalState(key)) {
        stopPolling(terminalNote(key));
      } else {
        beginPolling(normalized.id);
      }
      setInlineStatus($('deploy-busy'), 'Deployment started. Follow its progress below.');
      loadHistory({ announce: false });
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      var message = (error && error.message) || 'unknown error';
      if (error && error.status >= 400 && error.status < 500) {
        state.pendingDeploy = null;
        setInlineStatus($('deploy-busy'), 'Deployment request failed: ' + message, 'error');
      } else {
        setInlineStatus(
          $('deploy-busy'),
          'Deployment request failed: ' + message + ' You can retry when ready; the same idempotency key will be reused.',
          'error'
        );
      }
    } finally {
      state.deployBusy = false;
      updateDeployControls();
    }
  }

  /* ---------- Deploy: status & bounded polling ---------- */

  function normalizeDeployment(raw) {
    if (!raw || typeof raw !== 'object' || raw.id === null || raw.id === undefined) {
      throw new Error('The host returned an unexpected deployment response.');
    }
    var deploymentState = asText(raw.state, 'unknown') || 'unknown';
    return {
      id: asText(raw.id),
      namespace: asText(raw.namespace),
      state: deploymentState,
      release_id: raw.release_id === null || raw.release_id === undefined ? null : asText(raw.release_id),
      error: raw.error === null || raw.error === undefined ? null : asText(raw.error)
    };
  }

  function terminalNote(key) {
    if (key === 'active') {
      return 'Deployment is active. Automatic status checks stopped.';
    }
    if (key === 'failed') {
      return 'Deployment failed. Automatic status checks stopped.';
    }
    return 'Automatic status checks stopped.';
  }

  function boundNote() {
    return 'Automatic refresh stopped after 3 minutes. Choose Refresh status to check again.';
  }

  function renderDeploymentPlaceholder(message, hint) {
    var empty = $('deployment-empty');
    empty.replaceChildren();
    var line = document.createElement('p');
    line.textContent = message;
    empty.appendChild(line);
    if (hint) {
      var detail = document.createElement('p');
      detail.className = 'muted';
      detail.textContent = hint;
      empty.appendChild(detail);
    }
    empty.hidden = false;
    $('deployment-detail').hidden = true;
  }

  function applyDeployment(raw) {
    var dep = normalizeDeployment(raw);
    state.currentDeploymentId = dep.id;
    state.currentDeployment = dep;
    renderDeployment(dep);
    updateRefreshButton();
    return dep;
  }

  function renderDeployment(dep) {
    var key = dep.state.toLowerCase();
    var info = DEPLOYMENT_STATES[key];
    var known = !!info;
    var badge = $('deployment-state');
    badge.textContent = known ? info.label : (dep.state || 'Unknown');
    badge.setAttribute('data-state', known ? key : 'unknown');
    $('deployment-summary').textContent = known
      ? info.summary
      : 'The host reported an unrecognized deployment state: ' + (dep.state || 'unknown') + '.';
    $('deployment-id').textContent = dep.id;
    $('deployment-namespace').textContent = dep.namespace || '\u2014';
    $('deployment-release').textContent = dep.release_id || 'Not assigned yet';
    $('deployment-checked').textContent = formatClock(new Date());

    var failed = key === 'failed';
    $('deployment-error').hidden = !failed;
    $('deployment-error-text').textContent = failed
      ? (dep.error || 'The host did not report an error detail.')
      : '';
    $('deployment-tracker-wrap').hidden = failed;

    var index = STAGES.indexOf(key);
    var items = $('deployment-tracker').querySelectorAll('li');
    for (var i = 0; i < items.length; i += 1) {
      var item = items[i];
      var stage = STAGES[i];
      var status = 'pending';
      if (!failed && index >= 0) {
        if (key === 'active') {
          status = 'done';
        } else if (i < index) {
          status = 'done';
        } else if (i === index) {
          status = 'current';
        }
      }
      item.setAttribute('data-status', status);
      if (status === 'current') {
        item.setAttribute('aria-current', 'step');
      } else {
        item.removeAttribute('aria-current');
      }
      var stageLabel = DEPLOYMENT_STATES[stage] ? DEPLOYMENT_STATES[stage].label : stage;
      var statusLabel = status === 'done' ? 'completed' : (status === 'current' ? 'current stage' : 'pending');
      item.setAttribute('aria-label', stageLabel + ': ' + statusLabel);
    }

    $('deployment-empty').hidden = true;
    $('deployment-detail').hidden = false;
  }

  function updateRefreshButton() {
    var button = $('refresh-status');
    var disabled = !state.currentDeploymentId || state.refreshBusy || state.lookupBusy;
    button.disabled = disabled;
    button.textContent = state.refreshBusy ? 'Refreshing\u2026' : 'Refresh status';
  }

  function updateLookupControls() {
    var button = $('lookup-button');
    button.disabled = state.lookupBusy;
    button.textContent = state.lookupBusy ? 'Loading\u2026' : 'Load status';
  }

  function scheduleNextPoll(id, generation, delay) {
    state.pollTimer = window.setTimeout(function () {
      state.pollTimer = null;
      pollTick(id, generation);
    }, delay);
  }

  function beginPolling(id) {
    stopPolling();
    state.pollAttempts = 0;
    state.pollDeadline = Date.now() + POLL_MAX_MS;
    var generation = state.pollGeneration;
    setInlineStatus($('poll-note'), 'Automatic status checks are on: checking every 2 seconds for up to 3 minutes.');
    scheduleNextPoll(id, generation, POLL_INTERVAL_MS);
  }

  async function pollTick(id, generation) {
    if (generation !== state.pollGeneration || id !== state.currentDeploymentId || !state.token) {
      return;
    }
    if (Date.now() >= state.pollDeadline || state.pollAttempts >= POLL_MAX_ATTEMPTS) {
      stopPolling(boundNote());
      return;
    }
    state.pollAttempts += 1;
    try {
      var remaining = Math.max(1000, state.pollDeadline - Date.now());
      var raw = await api('GET', '/api/v1/deployments/' + encodeURIComponent(id), {
        timeoutMs: Math.min(10000, remaining)
      });
      if (generation !== state.pollGeneration || id !== state.currentDeploymentId) {
        return;
      }
      var dep = applyDeployment(raw);
      var key = dep.state.toLowerCase();
      if (isTerminalState(key)) {
        stopPolling(terminalNote(key));
        loadHistory({ announce: false });
        return;
      }
      if (Date.now() >= state.pollDeadline || state.pollAttempts >= POLL_MAX_ATTEMPTS) {
        stopPolling(boundNote());
        return;
      }
      scheduleNextPoll(id, generation, POLL_INTERVAL_MS);
    } catch (error) {
      if (generation !== state.pollGeneration) {
        return;
      }
      if (error && error.status === 401) {
        return;
      }
      if (error && error.status >= 400 && error.status < 500 && error.status !== 408 && error.status !== 429) {
        stopPolling('Automatic refresh stopped: ' + ((error && error.message) || 'status request was rejected'), 'error');
        return;
      }
      if (Date.now() >= state.pollDeadline || state.pollAttempts >= POLL_MAX_ATTEMPTS) {
        var last = error && error.message ? ' Last error: ' + error.message + '.' : '';
        stopPolling(boundNote() + last);
        return;
      }
      setInlineStatus($('poll-note'), 'Status check failed: ' + ((error && error.message) || 'unknown error') + ' Retrying automatically\u2026');
      scheduleNextPoll(id, generation, POLL_INTERVAL_MS);
    }
  }

  async function refreshCurrentDeployment() {
    if (!state.currentDeploymentId || state.refreshBusy || state.lookupBusy) {
      return;
    }
    var id = state.currentDeploymentId;
    stopPolling('Checking status\u2026');
    state.refreshBusy = true;
    updateRefreshButton();
    try {
      var raw = await api('GET', '/api/v1/deployments/' + encodeURIComponent(id), { timeoutMs: 30000 });
      if (state.currentDeploymentId !== id) {
        return;
      }
      var dep = applyDeployment(raw);
      var key = dep.state.toLowerCase();
      if (isTerminalState(key)) {
        stopPolling(terminalNote(key));
        loadHistory({ announce: false });
      } else {
        beginPolling(id);
      }
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      if (state.currentDeploymentId !== id) {
        return;
      }
      setInlineStatus($('poll-note'), 'Could not refresh status: ' + ((error && error.message) || 'unknown error'), 'error');
    } finally {
      state.refreshBusy = false;
      updateRefreshButton();
    }
  }

  async function loadDeploymentById(id) {
    var clean = asText(id).trim();
    var lookupStatus = $('lookup-status');
    if (state.lookupBusy) {
      return;
    }
    if (!clean) {
      setInlineStatus(lookupStatus, 'Enter a deployment ID to load.', 'error');
      $('lookup-id').focus();
      return;
    }
    var previousId = state.currentDeploymentId;
    var previousDeployment = state.currentDeployment;
    state.lookupBusy = true;
    state.currentDeploymentId = clean;
    stopPolling('Checking status\u2026');
    setInlineStatus(lookupStatus, 'Checking status\u2026');
    if (previousId !== clean) {
      state.currentDeployment = null;
      renderDeploymentPlaceholder('Loading deployment\u2026', 'Fetching the latest recorded status from this host.');
    }
    updateRefreshButton();
    updateLookupControls();
    try {
      var raw = await api('GET', '/api/v1/deployments/' + encodeURIComponent(clean), { timeoutMs: 30000 });
      if (state.currentDeploymentId !== clean) {
        return;
      }
      var dep = applyDeployment(raw);
      var key = dep.state.toLowerCase();
      $('lookup-id').value = '';
      setInlineStatus(lookupStatus, '');
      if (isTerminalState(key)) {
        stopPolling(terminalNote(key));
        loadHistory({ announce: false });
      } else {
        beginPolling(clean);
      }
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      if (state.currentDeploymentId !== clean) {
        return;
      }
      var message = 'Could not load deployment "' + clean + '": ' + ((error && error.message) || 'unknown error');
      if (previousDeployment && previousId) {
        state.currentDeploymentId = previousId;
        state.currentDeployment = previousDeployment;
        renderDeployment(previousDeployment);
        stopPolling('');
      } else {
        state.currentDeploymentId = null;
        state.currentDeployment = null;
        stopPolling('');
        renderDeploymentPlaceholder(
          'No deployment selected.',
          'Start a deployment above, or load one by ID below, to follow its progress.'
        );
      }
      setInlineStatus(lookupStatus, message, 'error');
    } finally {
      state.lookupBusy = false;
      updateRefreshButton();
      updateLookupControls();
    }
  }

  /* ---------- History ---------- */

  function outcomeMeta(outcome) {
    var raw = asText(outcome, '').trim();
    var key = raw.toLowerCase();
    var table = {
      activated: { label: 'Activated', className: 'badge--ok' },
      active: { label: 'Active', className: 'badge--ok' },
      succeeded: { label: 'Succeeded', className: 'badge--ok' },
      success: { label: 'Succeeded', className: 'badge--ok' },
      failed: { label: 'Failed', className: 'badge--danger' },
      failure: { label: 'Failed', className: 'badge--danger' },
      pending: { label: 'Pending', className: 'badge--warn' },
      unknown: { label: 'Unknown', className: '' }
    };
    if (table[key]) {
      return table[key];
    }
    if (!raw) {
      return { label: 'Unknown', className: '' };
    }
    return { label: raw.charAt(0).toUpperCase() + raw.slice(1), className: '' };
  }

  function textCell(text, className) {
    var td = document.createElement('td');
    if (className) {
      td.className = className;
    }
    td.textContent = text;
    return td;
  }

  function renderHistory(releases, loaded) {
    var tbody = $('history-body');
    tbody.replaceChildren();
    var list = Array.isArray(releases) ? releases : [];
    list.forEach(function (release) {
      if (!release || typeof release !== 'object') {
        return;
      }
      var tr = document.createElement('tr');

      var id = asText(release.id, '\u2014') || '\u2014';
      var namespace = asText(release.namespace, '\u2014') || '\u2014';
      var errorText = release.error === null || release.error === undefined ? '' : asText(release.error);

      tr.appendChild(textCell(id, 'cell-id'));

      var nsCell = document.createElement('td');
      nsCell.className = 'mono';
      nsCell.textContent = namespace;
      tr.appendChild(nsCell);

      var createdCell = document.createElement('td');
      var time = document.createElement('time');
      time.textContent = formatTimestamp(release.created_at);
      if (release.created_at !== null && release.created_at !== undefined && release.created_at !== '') {
        time.setAttribute('datetime', asText(release.created_at));
      }
      createdCell.appendChild(time);
      tr.appendChild(createdCell);

      var outcomeCell = document.createElement('td');
      var outcome = outcomeMeta(release.outcome);
      var badge = document.createElement('span');
      badge.className = 'badge' + (outcome.className ? ' ' + outcome.className : '');
      badge.textContent = outcome.label;
      outcomeCell.appendChild(badge);
      tr.appendChild(outcomeCell);

      if (errorText) {
        tr.appendChild(textCell(errorText, 'cell-error'));
      } else {
        tr.appendChild(textCell('\u2014', 'cell-muted'));
      }

      tbody.appendChild(tr);
    });
    $('history-empty').hidden = !loaded || list.length > 0;
  }

  async function loadHistory(options) {
    if (!state.me) {
      return false;
    }
    var opts = options || {};
    var requestId = state.historyRequestId + 1;
    state.historyRequestId = requestId;
    state.historyBusy = true;
    $('history-apply').disabled = true;
    $('history-clear').disabled = true;
    var status = $('history-status');
    if (!opts.quiet) {
      setInlineStatus(status, 'Loading history\u2026');
    }
    var namespace = $('history-namespace').value.trim();
    var path = '/api/v1/history' + (namespace ? '?namespace=' + encodeURIComponent(namespace) : '');
    try {
      var raw = await api('GET', path);
      if (requestId !== state.historyRequestId || !state.me) {
        return false;
      }
      if (!raw || typeof raw !== 'object' || !Array.isArray(raw.releases)) {
        throw new Error('The host returned an unexpected history response.');
      }
      renderHistory(raw.releases, true);
      if (opts.announce) {
        var count = raw.releases.length;
        setInlineStatus(status, 'Loaded ' + count + ' release' + (count === 1 ? '' : 's') + '.', 'ok');
      } else if (!opts.quiet) {
        setInlineStatus(status, '');
      }
      return true;
    } catch (error) {
      if (requestId !== state.historyRequestId) {
        return false;
      }
      if (error && error.status === 401) {
        return false;
      }
      setInlineStatus(status, 'Could not load history: ' + ((error && error.message) || 'unknown error'), 'error');
      return false;
    } finally {
      if (requestId === state.historyRequestId) {
        state.historyBusy = false;
        $('history-apply').disabled = false;
        $('history-clear').disabled = !isAdmin();
      }
    }
  }

  /* ---------- Admin: users ---------- */

  function findUser(id) {
    var target = asText(id);
    for (var i = 0; i < state.users.length; i += 1) {
      var user = state.users[i];
      if (user && asText(user.id) === target) {
        return user;
      }
    }
    return null;
  }

  function userDisplayName(id) {
    var user = findUser(id);
    if (user) {
      return asText(user.name, 'Unnamed user') || 'Unnamed user';
    }
    return asText(id, '\u2014') || '\u2014';
  }

  function syncUserNamespaceField() {
    var role = $('user-role').value;
    var namespaceInput = $('user-namespace');
    if (role === 'admin') {
      namespaceInput.disabled = true;
      namespaceInput.placeholder = 'Not used for admins';
    } else {
      namespaceInput.disabled = false;
      namespaceInput.placeholder = 'reports';
    }
  }

  function setUserFormBusy(busy) {
    $('user-create').disabled = busy;
    $('user-create').textContent = busy ? 'Creating\u2026' : 'Create user';
  }

  async function loadUsers(options) {
    if (!isAdmin()) {
      return false;
    }
    var opts = options || {};
    var requestId = state.usersRequestId + 1;
    state.usersRequestId = requestId;
    var status = $('users-status');
    if (!opts.quiet) {
      setInlineStatus(status, 'Loading users\u2026');
    }
    try {
      var raw = await api('GET', '/api/v1/users');
      if (requestId !== state.usersRequestId || !isAdmin()) {
        return false;
      }
      if (!raw || typeof raw !== 'object' || !Array.isArray(raw.users)) {
        throw new Error('The host returned an unexpected users response.');
      }
      state.users = raw.users.filter(function (user) {
        return !!user && typeof user === 'object';
      });
      state.usersLoaded = true;
      renderUsers();
      refreshKeyUserSelect();
      if (state.keysLoaded) {
        renderKeys();
      }
      if (opts.announce) {
        var count = state.users.length;
        setInlineStatus(status, 'Loaded ' + count + ' user' + (count === 1 ? '' : 's') + '.', 'ok');
      } else if (!opts.quiet) {
        setInlineStatus(status, '');
      }
      return true;
    } catch (error) {
      if (requestId !== state.usersRequestId) {
        return false;
      }
      if (error && error.status === 401) {
        return false;
      }
      setInlineStatus(status, 'Could not load users: ' + ((error && error.message) || 'unknown error'), 'error');
      return false;
    }
  }

  function renderUsers() {
    var tbody = $('users-body');
    tbody.replaceChildren();
    var users = Array.isArray(state.users) ? state.users : [];
    users.forEach(function (user) {
      if (!user || typeof user !== 'object') {
        return;
      }
      var id = asText(user.id);
      var name = asText(user.name, 'Unnamed user') || 'Unnamed user';
      var role = asText(user.role, '\u2014') || '\u2014';
      var namespace = user.namespace === null || user.namespace === undefined || user.namespace === ''
        ? (role === 'admin' ? 'All namespaces' : 'Unassigned')
        : asText(user.namespace);
      var disabled = user.disabled === true;

      var tr = document.createElement('tr');

      var nameCell = document.createElement('td');
      var nameLine = document.createElement('div');
      nameLine.textContent = name;
      nameCell.appendChild(nameLine);
      if (id) {
        var idLine = document.createElement('div');
        idLine.className = 'cell-id cell-muted';
        idLine.textContent = id;
        nameCell.appendChild(idLine);
      }
      tr.appendChild(nameCell);

      var roleCell = document.createElement('td');
      var roleBadge = document.createElement('span');
      roleBadge.className = 'badge' + (role === 'admin' ? ' badge--accent' : '');
      roleBadge.textContent = role === 'admin' ? 'Admin' : (role === 'deployer' ? 'Deployer' : role);
      roleCell.appendChild(roleBadge);
      tr.appendChild(roleCell);

      var nsCell = document.createElement('td');
      nsCell.className = namespace === 'All namespaces' || namespace === 'Unassigned' ? 'cell-muted' : 'mono';
      nsCell.textContent = namespace;
      tr.appendChild(nsCell);

      var statusCell = document.createElement('td');
      var statusBadge = document.createElement('span');
      statusBadge.className = 'badge ' + (disabled ? 'badge--danger' : 'badge--ok');
      statusBadge.textContent = disabled ? 'Disabled' : 'Active';
      statusCell.appendChild(statusBadge);
      tr.appendChild(statusCell);

      var actionCell = document.createElement('td');
      actionCell.className = 'cell-action';
      if (disabled || !id) {
        var none = document.createElement('span');
        none.className = 'cell-muted';
        none.textContent = '\u2014';
        actionCell.appendChild(none);
      } else {
        var disableButton = document.createElement('button');
        disableButton.type = 'button';
        disableButton.className = 'button button--small button--danger';
        disableButton.textContent = 'Disable';
        disableButton.disabled = state.userBusy;
        disableButton.addEventListener('click', function () {
          disableUser(id, name, disableButton);
        });
        actionCell.appendChild(disableButton);
      }
      tr.appendChild(actionCell);

      tbody.appendChild(tr);
    });
    $('users-empty').hidden = !state.usersLoaded || users.length > 0;
  }

  async function disableUser(id, name, button) {
    if (state.userBusy) {
      return;
    }
    if (!window.confirm('Disable user "' + name + '"? They will no longer be able to authenticate with their API keys.')) {
      return;
    }
    state.userBusy = true;
    if (button) {
      button.disabled = true;
    }
    setInlineStatus($('users-status'), 'Disabling user "' + name + '"\u2026');
    try {
      await api('DELETE', '/api/v1/users/' + encodeURIComponent(id));
      if (!state.me) {
        return;
      }
      var results = await Promise.all([
        loadUsers({ quiet: true }),
        loadKeys({ quiet: true })
      ]);
      if (results[0] && results[1]) {
        setInlineStatus($('users-status'), 'User "' + name + '" disabled.', 'ok');
      }
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      setInlineStatus($('users-status'), 'Could not disable user: ' + ((error && error.message) || 'unknown error'), 'error');
    } finally {
      state.userBusy = false;
      renderUsers();
    }
  }

  async function createUser(event) {
    if (event) {
      event.preventDefault();
    }
    if (state.userBusy || !isAdmin()) {
      return;
    }
    var nameInput = $('user-name');
    var roleSelect = $('user-role');
    var namespaceInput = $('user-namespace');
    var name = nameInput.value.trim();
    var role = roleSelect.value;
    var namespace = namespaceInput.value.trim();
    if (!name) {
      setInlineStatus($('users-status'), 'Enter a name for the user.', 'error');
      nameInput.focus();
      return;
    }
    if (role !== 'admin' && role !== 'deployer') {
      setInlineStatus($('users-status'), 'Choose either the admin or deployer role.', 'error');
      return;
    }
    if (role === 'deployer' && !namespace) {
      setInlineStatus($('users-status'), 'Deployers need a namespace. Enter the namespace this user can deploy to.', 'error');
      namespaceInput.focus();
      return;
    }
    state.userBusy = true;
    setUserFormBusy(true);
    setInlineStatus($('users-status'), 'Creating user\u2026');
    try {
      await api('POST', '/api/v1/users', {
        body: JSON.stringify({
          name: name,
          role: role,
          namespace: role === 'admin' ? null : namespace
        })
      });
      if (!state.me) {
        return;
      }
      nameInput.value = '';
      namespaceInput.value = '';
      var results = await Promise.all([
        loadUsers({ quiet: true }),
        loadKeys({ quiet: true })
      ]);
      if (results[0] && results[1]) {
        setInlineStatus($('users-status'), 'User "' + name + '" created.', 'ok');
      }
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      setInlineStatus($('users-status'), 'Could not create user: ' + ((error && error.message) || 'unknown error'), 'error');
    } finally {
      state.userBusy = false;
      setUserFormBusy(false);
      renderUsers();
    }
  }

  /* ---------- Admin: API keys ---------- */

  function setKeyFormBusy(busy) {
    $('key-create').disabled = busy;
    $('key-create').textContent = busy ? 'Creating\u2026' : 'Create key';
  }

  function refreshKeyUserSelect() {
    var select = $('key-user');
    if (!select) {
      return;
    }
    var previous = select.value;
    select.replaceChildren();
    var users = Array.isArray(state.users) ? state.users : [];
    var enabled = users.filter(function (user) {
      return user && typeof user === 'object' && user.disabled !== true && user.id !== null && user.id !== undefined && asText(user.id) !== '';
    });
    if (enabled.length === 0) {
      var placeholder = document.createElement('option');
      placeholder.value = '';
      placeholder.textContent = users.length > 0 ? 'No active users' : 'No users yet';
      select.appendChild(placeholder);
      select.disabled = true;
      return;
    }
    select.disabled = false;
    enabled.forEach(function (user) {
      var option = document.createElement('option');
      option.value = asText(user.id);
      option.textContent = asText(user.name, 'Unnamed user') || 'Unnamed user';
      select.appendChild(option);
    });
    var stillThere = enabled.some(function (user) {
      return asText(user.id) === previous;
    });
    if (stillThere) {
      select.value = previous;
    }
  }

  async function loadKeys(options) {
    if (!isAdmin()) {
      return false;
    }
    var opts = options || {};
    var requestId = state.keysRequestId + 1;
    state.keysRequestId = requestId;
    var status = $('keys-status');
    if (!opts.quiet) {
      setInlineStatus(status, 'Loading API keys\u2026');
    }
    try {
      var raw = await api('GET', '/api/v1/keys');
      if (requestId !== state.keysRequestId || !isAdmin()) {
        return false;
      }
      if (!raw || typeof raw !== 'object' || !Array.isArray(raw.keys)) {
        throw new Error('The host returned an unexpected API keys response.');
      }
      state.keys = raw.keys.filter(function (key) {
        return !!key && typeof key === 'object';
      });
      state.keysLoaded = true;
      renderKeys();
      if (opts.announce) {
        var count = state.keys.length;
        setInlineStatus(status, 'Loaded ' + count + ' key' + (count === 1 ? '' : 's') + '.', 'ok');
      } else if (!opts.quiet) {
        setInlineStatus(status, '');
      }
      return true;
    } catch (error) {
      if (requestId !== state.keysRequestId) {
        return false;
      }
      if (error && error.status === 401) {
        return false;
      }
      setInlineStatus(status, 'Could not load API keys: ' + ((error && error.message) || 'unknown error'), 'error');
      return false;
    }
  }

  function renderKeys() {
    var tbody = $('keys-body');
    tbody.replaceChildren();
    var keys = Array.isArray(state.keys) ? state.keys : [];
    keys.forEach(function (key) {
      if (!key || typeof key !== 'object') {
        return;
      }
      var id = asText(key.id);
      var name = asText(key.name, '\u2014') || '\u2014';
      var revoked = key.revoked === true;

      var tr = document.createElement('tr');
      tr.appendChild(textCell(name));

      var userCell = document.createElement('td');
      userCell.textContent = userDisplayName(key.user_id);
      tr.appendChild(userCell);

      tr.appendChild(textCell(id || '\u2014', 'cell-id'));

      var statusCell = document.createElement('td');
      var badge = document.createElement('span');
      badge.className = 'badge ' + (revoked ? 'badge--danger' : 'badge--ok');
      badge.textContent = revoked ? 'Revoked' : 'Active';
      statusCell.appendChild(badge);
      tr.appendChild(statusCell);

      var actionCell = document.createElement('td');
      actionCell.className = 'cell-action';
      if (revoked || !id) {
        var none = document.createElement('span');
        none.className = 'cell-muted';
        none.textContent = '\u2014';
        actionCell.appendChild(none);
      } else {
        var revokeButton = document.createElement('button');
        revokeButton.type = 'button';
        revokeButton.className = 'button button--small button--danger';
        revokeButton.textContent = 'Revoke';
        revokeButton.disabled = state.keyBusy;
        revokeButton.addEventListener('click', function () {
          revokeKey(id, name, revokeButton);
        });
        actionCell.appendChild(revokeButton);
      }
      tr.appendChild(actionCell);

      tbody.appendChild(tr);
    });
    $('keys-empty').hidden = !state.keysLoaded || keys.length === 0;
  }

  function showTokenPanel(created) {
    var token = asText(created.token);
    if (!token) {
      throw new Error('The host did not return a token for the new key.');
    }
    var userId = asText(created.user_id);
    var panel = $('token-panel');
    var input = $('token-value');
    $('token-user').textContent = userDisplayName(userId);
    input.value = token;
    $('token-copy-status').textContent = '';
    panel.hidden = false;
    input.focus();
    input.select();
  }

  async function createKey(event) {
    if (event) {
      event.preventDefault();
    }
    if (state.keyBusy || !isAdmin()) {
      return;
    }
    var userSelect = $('key-user');
    var nameInput = $('key-name');
    var userId = userSelect.value;
    var name = nameInput.value.trim();
    if (!userId) {
      setInlineStatus($('keys-status'), 'Create an active user before issuing an API key.', 'error');
      return;
    }
    if (!name) {
      setInlineStatus($('keys-status'), 'Enter a name for the key.', 'error');
      nameInput.focus();
      return;
    }
    state.keyBusy = true;
    setKeyFormBusy(true);
    setInlineStatus($('keys-status'), 'Creating API key\u2026');
    try {
      var raw = await api('POST', '/api/v1/keys', {
        body: JSON.stringify({ user_id: userId, name: name })
      });
      if (!state.me) {
        return;
      }
      if (!raw || typeof raw !== 'object') {
        throw new Error('The host returned an unexpected API key response.');
      }
      showTokenPanel(raw);
      nameInput.value = '';
      var ok = await loadKeys({ quiet: true });
      if (ok) {
        setInlineStatus($('keys-status'), 'API key "' + name + '" created. Copy the token above now; it will not be shown again.', 'ok');
      }
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      setInlineStatus($('keys-status'), 'Could not create API key: ' + ((error && error.message) || 'unknown error'), 'error');
    } finally {
      state.keyBusy = false;
      setKeyFormBusy(false);
      renderKeys();
    }
  }

  async function revokeKey(id, name, button) {
    if (state.keyBusy) {
      return;
    }
    if (!window.confirm('Revoke API key "' + name + '"? Clients using it will no longer be able to authenticate.')) {
      return;
    }
    state.keyBusy = true;
    if (button) {
      button.disabled = true;
    }
    setInlineStatus($('keys-status'), 'Revoking API key "' + name + '"\u2026');
    try {
      await api('DELETE', '/api/v1/keys/' + encodeURIComponent(id));
      if (!state.me) {
        return;
      }
      var ok = await loadKeys({ quiet: true });
      if (ok) {
        setInlineStatus($('keys-status'), 'API key "' + name + '" revoked.', 'ok');
      }
    } catch (error) {
      if (error && error.status === 401) {
        return;
      }
      setInlineStatus($('keys-status'), 'Could not revoke API key: ' + ((error && error.message) || 'unknown error'), 'error');
    } finally {
      state.keyBusy = false;
      renderKeys();
    }
  }

  async function copyToken() {
    var input = $('token-value');
    var copyStatus = $('token-copy-status');
    if (!input.value) {
      return;
    }
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
        await navigator.clipboard.writeText(input.value);
        setInlineStatus(copyStatus, 'Copied to clipboard.', 'ok');
        return;
      }
      throw new Error('Clipboard unavailable');
    } catch (error) {
      input.focus();
      input.select();
      var copied = false;
      try {
        copied = document.execCommand('copy');
      } catch (copyError) {
        copied = false;
      }
      if (copied) {
        setInlineStatus(copyStatus, 'Copied to clipboard.', 'ok');
      } else {
        setInlineStatus(copyStatus, 'Could not copy automatically. The key is selected; press Ctrl+C or Cmd+C.', 'error');
      }
    }
  }

  function dismissToken() {
    clearTokenPanel();
    $('key-name').focus();
  }

  function loadAdmin(options) {
    return Promise.allSettled([
      loadUsers(options),
      loadKeys(options)
    ]);
  }

  /* ---------- Wiring ---------- */

  function bindEvents() {
    $('auth-form').addEventListener('submit', handleAuthSubmit);
    $('sign-out').addEventListener('click', function () {
      signOut({ expired: false });
    });

    var tabs = Array.prototype.slice.call(document.querySelectorAll('.tab'));
    tabs.forEach(function (tab) {
      tab.addEventListener('click', function () {
        switchTab(tab.getAttribute('data-tab'), { focus: false });
      });
      tab.addEventListener('keydown', function (event) {
        var list = visibleTabs();
        var index = list.indexOf(tab);
        var next = null;
        if (event.key === 'ArrowRight') {
          next = list[(index + 1) % list.length];
        } else if (event.key === 'ArrowLeft') {
          next = list[(index - 1 + list.length) % list.length];
        } else if (event.key === 'Home') {
          next = list[0];
        } else if (event.key === 'End') {
          next = list[list.length - 1];
        } else {
          return;
        }
        event.preventDefault();
        if (next) {
          switchTab(next.getAttribute('data-tab'), { focus: true });
        }
      });
    });

    $('bundle-file').addEventListener('change', handleBundleChange);
    $('plan-button').addEventListener('click', previewPlan);
    $('deploy-form').addEventListener('submit', startDeployment);
    $('refresh-status').addEventListener('click', refreshCurrentDeployment);
    $('lookup-form').addEventListener('submit', function (event) {
      event.preventDefault();
      loadDeploymentById($('lookup-id').value);
    });

    $('history-form').addEventListener('submit', function (event) {
      event.preventDefault();
      if (state.historyBusy) {
        return;
      }
      loadHistory({ announce: true });
    });
    $('history-clear').addEventListener('click', function () {
      if (state.historyBusy || !state.me) {
        return;
      }
      if (isAdmin()) {
        $('history-namespace').value = '';
      } else {
        $('history-namespace').value = state.me.namespace || '';
      }
      loadHistory({ announce: true });
    });

    $('user-role').addEventListener('change', syncUserNamespaceField);
    $('user-form').addEventListener('submit', createUser);
    $('key-form').addEventListener('submit', createKey);
    $('token-copy').addEventListener('click', copyToken);
    $('token-dismiss').addEventListener('click', dismissToken);
  }

  function init() {
    bindEvents();
    syncUserNamespaceField();
    resetWorkspaceState();
    setAuthBusy(false);
    $('auth-view').hidden = false;
    $('app-view').hidden = true;
    $('session-bar').hidden = true;
    $('api-key').focus();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
