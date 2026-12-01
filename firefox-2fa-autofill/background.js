// Cross-browser compatibility: use browser.* when available, fallback to chrome.*
const hasBrowserNamespace = typeof browser !== 'undefined';
const browserAPI = hasBrowserNamespace ? browser : chrome;

function storageGet(key) {
  if (hasBrowserNamespace) {
    return browserAPI.storage.local.get(key);
  }
  return new Promise((resolve, reject) => {
    browserAPI.storage.local.get(key, (result) => {
      const err = browserAPI.runtime?.lastError;
      if (err) {
        reject(new Error(err.message));
        return;
      }
      resolve(result || {});
    });
  });
}

function storageSet(data) {
  if (hasBrowserNamespace) {
    return browserAPI.storage.local.set(data);
  }
  return new Promise((resolve, reject) => {
    browserAPI.storage.local.set(data, () => {
      const err = browserAPI.runtime?.lastError;
      if (err) {
        reject(new Error(err.message));
        return;
      }
      resolve();
    });
  });
}

// Background script - stores codes from Google Voice and releases them only to extension pages

const EXTENSION_URL_PREFIXES = ['chrome-extension://', 'moz-extension://', 'safari-web-extension://'];
const CODE_READ_TYPES = new Set(['REQUEST_CODE', 'GET_ALL_CODES', 'GET_STATUS']);

// Content scripts run inside web pages, so their sender.url is the page URL. Only the
// extension's own pages (popup) have a URL under the extension's base URL.
function isExtensionPage(sender) {
  const url = typeof sender?.url === 'string' ? sender.url : '';
  if (!url) return false;
  let base = null;
  try {
    base = browserAPI.runtime.getURL ? browserAPI.runtime.getURL('') : null;
  } catch (e) {
    base = null;
  }
  if (base) return url.startsWith(base);
  return EXTENSION_URL_PREFIXES.some(prefix => url.startsWith(prefix));
}

let recentCodes = []; // { code, timestamp, source }
const MAX_CODES = 10;
const CODE_EXPIRY = 15 * 60 * 1000; // 15 minutes

// Restore codes from session storage (survives MV3 service worker restarts)
if (typeof browserAPI.storage?.session !== "undefined") {
  browserAPI.storage.session.get("recentCodes").then(result => {
    if (result?.recentCodes) recentCodes = result.recentCodes;
  }).catch(() => {});
}

function persistCodes() {
  if (typeof browserAPI.storage?.session !== "undefined") {
    browserAPI.storage.session.set({ recentCodes }).catch(() => {});
  }
}

// Listen for messages from content scripts and the popup
browserAPI.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (!message) return false;

  if (CODE_READ_TYPES.has(message.type) && !isExtensionPage(sender)) {
    sendResponse({ error: 'forbidden' });
    return false;
  }

  if (message.type === 'NEW_CODE') {
    // Received a new 2FA code from Google Voice
    const { code, source, timestamp } = message;

    console.log('[2FA Autofill] New code received:', code, 'from:', source);

    // Check if this code already exists
    const existingIndex = recentCodes.findIndex(c => c.code === code);
    if (existingIndex >= 0) {
      // Update timestamp and move to front
      recentCodes.splice(existingIndex, 1);
    }

    // Add to front of list
    recentCodes.unshift({
      code,
      source: source || extractSourceFromMessage(message.messageText),
      timestamp: timestamp || Date.now()
    });

    // Keep only recent codes
    recentCodes = recentCodes.slice(0, MAX_CODES);

    // Clean up expired codes
    cleanupExpiredCodes();

    // Persist to storage
    storageSet({ recentCodes }).catch(err => {
      console.error('[2FA Autofill] Error persisting codes:', err);
    });

    sendResponse({ success: true });
  }

  if (message.type === 'REQUEST_CODE') {
    // Popup requesting the latest code
    cleanupExpiredCodes();

    if (recentCodes.length > 0) {
      const latest = recentCodes[0];
      sendResponse({
        code: latest.code,
        timestamp: latest.timestamp,
        source: latest.source
      });
    } else {
      sendResponse({ code: null, waiting: true });
    }
  }

  if (message.type === 'GET_ALL_CODES') {
    // Popup requesting all recent codes
    cleanupExpiredCodes();
    sendResponse({ codes: recentCodes });
  }

  if (message.type === 'CODE_FILLED') {
    // Code was successfully filled
    console.log('[2FA Autofill] Code filled:', message.code);
    sendResponse({ success: true });
  }

  if (message.type === 'GET_STATUS') {
    // Legacy: popup requesting status
    cleanupExpiredCodes();
    const latest = recentCodes[0];
    sendResponse({
      hasCode: recentCodes.length > 0,
      code: latest?.code,
      timestamp: latest?.timestamp,
      source: latest?.source
    });
  }

  return true; // Keep message channel open for async response
});

// Try to extract source/sender from message text
function extractSourceFromMessage(text) {
  if (!text) return null;

  // Common patterns for service names in 2FA messages
  const patterns = [
    /^(\w+):/,                           // "ServiceName: Your code..."
    /from\s+(\w+)/i,                     // "...from Google"
    /(\w+)\s+verification/i,             // "Google verification code"
    /(\w+)\s+code/i,                     // "Amazon code is..."
  ];

  for (const pattern of patterns) {
    const match = text.match(pattern);
    if (match && match[1].length > 1 && match[1].length < 20) {
      return match[1];
    }
  }

  return null;
}

// Remove codes older than 15 minutes
function cleanupExpiredCodes() {
  const now = Date.now();
  recentCodes = recentCodes.filter(c => (now - c.timestamp) < CODE_EXPIRY);
}

// Load stored codes on startup
storageGet('recentCodes').then(result => {
  if (result.recentCodes) {
    recentCodes = result.recentCodes;
    cleanupExpiredCodes();
  }
}).catch(err => {
  console.error('[2FA Autofill] Error loading stored codes:', err);
});

console.log('[2FA Autofill] Background script loaded');
