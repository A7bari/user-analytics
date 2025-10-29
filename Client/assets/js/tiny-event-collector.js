/* tiny-event-collector.js
 * Lightweight client for sending RawEventDto payloads.
 * Works in any modern browser; no dependencies.
 */
(function (global) {
  const DEFAULT_BATCH_SIZE = 10;
  const MAX_RETRIES = 3;
  const RETRY_BASE_DELAY_MS = 500;

  const FIELDS_LIMITS = {
    cacheBuster: 32,
    visitorId: 64,
    userId: 64,
    pageUrl: 2048,
    referrerUrl: 2048,
    actionName: 256,
    eventCategory: 64,
    eventAction: 64,
    eventLabel: 64,
    errorMessage: 512,
    errorUrl: 2048,
    errorStack: 4096,
  };

  function truncate(str, max) {
    if (str == null) return str;
    const s = String(str);
    return s.length > max ? s.slice(0, max) : s;
  }

  function nowEpochMs() {
    return Date.now();
  }

  function randomBase36(len) {
    return Math.random().toString(36).slice(2, 2 + Math.max(1, len));
  }

  function isPositiveInt(v) { return Number.isInteger(v) && v > 0; }
  function isNonNegInt(v) { return Number.isInteger(v) && v >= 0; }
  function isNonNegNumber(v) { return typeof v === 'number' && v >= 0; }

  function safeUrl(u) {
    try { return String(new URL(u, location.href)); }
    catch { return String(u || ''); }
  }

  function clampDto(dto) {
    // Conform to size constraints (server also validates)
    const c = { ...dto };

    c.cacheBuster = truncate(c.cacheBuster, FIELDS_LIMITS.cacheBuster);
    c.visitorId   = truncate(c.visitorId,   FIELDS_LIMITS.visitorId);
    c.userId      = truncate(c.userId,      FIELDS_LIMITS.userId);
    c.pageUrl     = truncate(c.pageUrl,     FIELDS_LIMITS.pageUrl);
    c.referrerUrl = truncate(c.referrerUrl, FIELDS_LIMITS.referrerUrl);
    c.actionName  = truncate(c.actionName,  FIELDS_LIMITS.actionName);
    c.eventCategory = truncate(c.eventCategory, FIELDS_LIMITS.eventCategory);
    c.eventAction   = truncate(c.eventAction,   FIELDS_LIMITS.eventAction);
    c.eventLabel    = truncate(c.eventLabel,    FIELDS_LIMITS.eventLabel);

    c.errorMessage = truncate(c.errorMessage, FIELDS_LIMITS.errorMessage);
    c.errorUrl     = truncate(c.errorUrl,     FIELDS_LIMITS.errorUrl);
    c.errorStack   = truncate(c.errorStack,   FIELDS_LIMITS.errorStack);

    // Number constraints
    if (c.eventValue != null && !isNonNegNumber(c.eventValue)) delete c.eventValue;
    ['errorLine','errorColumn','perfNetworkMs','perfServerMs','perfTransferMs','perfDomInteractiveMs','perfDomCompleteMs','perfOnloadMs']
      .forEach(k => {
        if (c[k] != null) {
          const n = Number(c[k]);
          if (!Number.isFinite(n) || n < 0) delete c[k];
          else c[k] = Math.floor(n);
        }
      });

    // Required fields sanity
    if (!isPositiveInt(c.siteId)) throw new Error('siteId must be a positive integer');
    if (!c.clientTs || c.clientTs > nowEpochMs()) c.clientTs = nowEpochMs();
    if (!c.visitorId) throw new Error('visitorId is required');
    if (!c.pageUrl) throw new Error('pageUrl is required');

    return c;
  }

  function collectPerf() {
    // Basic paint/perf approximations; all are optional
    const nav = performance.getEntriesByType?.('navigation')?.[0];
    if (!nav) return {};

    return {
      perfNetworkMs:      Math.max(0, Math.round(nav.domainLookupEnd - nav.startTime)),
      perfServerMs:       Math.max(0, Math.round(nav.responseStart - nav.requestStart)),
      perfTransferMs:     Math.max(0, Math.round(nav.responseEnd - nav.responseStart)),
      perfDomInteractiveMs: Math.max(0, Math.round(nav.domInteractive - nav.startTime)),
      perfDomCompleteMs:    Math.max(0, Math.round(nav.domComplete - nav.startTime)),
      perfOnloadMs:         Math.max(0, Math.round(nav.loadEventEnd - nav.startTime)),
    };
  }

  function backoffDelay(attempt) {
    // attempt: 0..MAX_RETRIES-1
    const jitter = Math.random() * 200;
    return RETRY_BASE_DELAY_MS * Math.pow(2, attempt) + jitter;
  }

  class EventCollector {
    constructor() {
      this._config = null;
      this._queue = [];
      this._sending = false;
      this._retryCount = 0;
      this._flushTimer = null;

      // auto flush when tab hides/closes
      const visHandler = () => { this.flush({ useBeacon: true }); };
      window.addEventListener('visibilitychange', () => {
        if (document.visibilityState === 'hidden') visHandler();
      });
      window.addEventListener('pagehide', visHandler);
      window.addEventListener('beforeunload', visHandler);
    }

    init(config) {
      // config: { endpoint, siteId, visitorId, userId?, recordingFlag?, batchSize?, autoPageview?, autoErrors?, autoPerf? }
      if (!config || !config.endpoint) throw new Error('endpoint is required');
      if (!isPositiveInt(config.siteId)) throw new Error('siteId must be a positive integer');
      if (!config.visitorId) throw new Error('visitorId is required');

      this._config = {
        endpoint: String(config.endpoint),
        siteId: config.siteId,
        visitorId: truncate(config.visitorId, FIELDS_LIMITS.visitorId),
        userId: config.userId ? truncate(config.userId, FIELDS_LIMITS.userId) : undefined,
        recordingFlag: Boolean(config.recordingFlag),
        batchSize: Number.isInteger(config.batchSize) && config.batchSize > 0 ? config.batchSize : DEFAULT_BATCH_SIZE,
        autoPageview: config.autoPageview !== false,
        autoErrors: config.autoErrors !== false,
        autoPerf: config.autoPerf !== false,
      };

      if (this._config.autoErrors) this._installErrorHooks();
      if (this._config.autoPageview) this.trackPageView();

      return this;
    }

    _installErrorHooks() {
      // window.onerror
      window.addEventListener('error', (e) => {
        const msg = (e?.error && e.error.message) || e.message || 'Script error';
        const stack = (e?.error && e.error.stack) || '';
        const file = e?.filename || (e?.target && e.target.src) || location.href;
        const line = e?.lineno;
        const col  = e?.colno;

        this.trackError({
          errorMessage: msg,
          errorUrl: safeUrl(file),
          errorLine: Number.isInteger(line) ? line : undefined,
          errorColumn: Number.isInteger(col) ? col : undefined,
          errorStack: stack,
          actionName: 'window.onerror'
        });
      }, true);

      // unhandledrejection
      window.addEventListener('unhandledrejection', (e) => {
        const reason = e?.reason;
        const msg = (reason && (reason.message || String(reason))) || 'Unhandled promise rejection';
        const stack = (reason && reason.stack) || '';
        this.trackError({
          errorMessage: msg,
          errorUrl: safeUrl(location.href),
          errorStack: stack,
          actionName: 'unhandledrejection'
        });
      });
    }

    _basePayload(partial = {}) {
      if (!this._config) throw new Error('Call init() first');

      const perf = this._config.autoPerf ? collectPerf() : {};
      const payload = {
        siteId: this._config.siteId,
        recordingFlag: this._config.recordingFlag === true,
        cacheBuster: truncate(randomBase36(12), FIELDS_LIMITS.cacheBuster),
        clientTs: nowEpochMs(),
        visitorId: this._config.visitorId,
        userId: this._config.userId,
        pageUrl: safeUrl(location.href),
        referrerUrl: truncate(document.referrer || '', FIELDS_LIMITS.referrerUrl),
        ...perf,
        ...partial
      };
      return clampDto(payload);
    }

    trackPageView(details = {}) {
      const dto = this._basePayload({
        actionName: truncate(details.actionName || 'page_view', FIELDS_LIMITS.actionName)
      });
      this._enqueue(dto);
    }

    trackEvent({ category, action, label, value, actionName } = {}) {
      const dto = this._basePayload({
        actionName: truncate(actionName || 'event', FIELDS_LIMITS.actionName),
        eventCategory: truncate(category || '', FIELDS_LIMITS.eventCategory),
        eventAction: truncate(action || '', FIELDS_LIMITS.eventAction),
        eventLabel: truncate(label || '', FIELDS_LIMITS.eventLabel),
        eventValue: value != null ? Number(value) : undefined
      });
      this._enqueue(dto);
    }

    trackError({ errorMessage, errorUrl, errorLine, errorColumn, errorStack, actionName } = {}) {
      const dto = this._basePayload({
        actionName: truncate(actionName || 'error', FIELDS_LIMITS.actionName),
        errorMessage: truncate(errorMessage || 'Unknown error', FIELDS_LIMITS.errorMessage),
        errorUrl: truncate(errorUrl || safeUrl(location.href), FIELDS_LIMITS.errorUrl),
        errorLine: Number.isInteger(errorLine) && errorLine > 0 ? errorLine : undefined,
        errorColumn: Number.isInteger(errorColumn) && errorColumn >= 0 ? errorColumn : undefined,
        errorStack: truncate(errorStack || '', FIELDS_LIMITS.errorStack)
      });
      this._enqueue(dto);
    }

    identify({ visitorId, userId }) {
      if (!this._config) throw new Error('Call init() first');
      if (visitorId) this._config.visitorId = truncate(String(visitorId), FIELDS_LIMITS.visitorId);
      if (userId != null) this._config.userId = truncate(String(userId), FIELDS_LIMITS.userId);
    }

    _enqueue(dto) {
      this._queue.push(dto);
      if (this._queue.length >= this._config.batchSize) {
        this.flush();
      } else {
        // schedule a gentle flush soon
        clearTimeout(this._flushTimer);
        this._flushTimer = setTimeout(() => this.flush(), 3000);
      }
    }

    async flush(opts = {}) {
      if (!this._config || this._sending || this._queue.length === 0) return;
      this._sending = true;
      clearTimeout(this._flushTimer);

      const batch = this._queue.splice(0, this._config.batchSize);
      try {
        const ok = opts.useBeacon && navigator.sendBeacon
          ? navigator.sendBeacon(this._config.endpoint, JSON.stringify(batch))
          : await this._postJSON(this._config.endpoint, batch);

        if (!ok) throw new Error('Transport failed');

        // success: reset retry counter
        this._retryCount = 0;
      } catch (err) {
        // put items back to the front of the queue
        this._queue = batch.concat(this._queue);

        if (this._retryCount < MAX_RETRIES) {
          const delay = backoffDelay(this._retryCount++);
          setTimeout(() => this.flush(), delay);
        } else {
          // give up this batch; drop to avoid infinite loop
          this._retryCount = 0;
        }
      } finally {
        this._sending = false;
      }
    }

    async _postJSON(url, body) {
      const res = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' },
        keepalive: true,
        body: JSON.stringify(body.length ? body : [body]),
      });
      return res.ok;
    }
  }

  // Singleton export
  const instance = new EventCollector();
  global.TinyEventCollector = instance;

})(window);
