// Cross-browser compatibility: use browser.* when available, fallback to chrome.*
const hasBrowserNamespace = typeof browser !== 'undefined';
const browserAPI = hasBrowserNamespace ? browser : chrome;

function sendRuntimeMessage(message) {
  if (hasBrowserNamespace) {
    return browserAPI.runtime.sendMessage(message);
  }
  return new Promise((resolve, reject) => {
    browserAPI.runtime.sendMessage(message, (response) => {
      const err = browserAPI.runtime?.lastError;
      if (err) {
        reject(new Error(err.message));
        return;
      }
      resolve(response);
    });
  });
}

function queryActiveTab() {
  const query = { active: true, currentWindow: true };
  if (hasBrowserNamespace) {
    return browserAPI.tabs.query(query).then(tabs => tabs?.[0]);
  }
  return new Promise((resolve, reject) => {
    browserAPI.tabs.query(query, (tabs) => {
      const err = browserAPI.runtime?.lastError;
      if (err) {
        reject(new Error(err.message));
        return;
      }
      resolve(tabs?.[0]);
    });
  });
}

function sendTabMessage(tabId, message) {
  if (hasBrowserNamespace) {
    return browserAPI.tabs.sendMessage(tabId, message);
  }
  return new Promise((resolve, reject) => {
    browserAPI.tabs.sendMessage(tabId, message, (response) => {
      const err = browserAPI.runtime?.lastError;
      if (err) {
        reject(new Error(err.message));
        return;
      }
      resolve(response);
    });
  });
}

// Popup script - shows recent codes with sender info

const FIFTEEN_MINUTES = 15 * 60 * 1000;

// The web tab a code would be filled into, captured when the popup renders so the
// button label and the fill target are the same tab and origin.
async function activeFillTarget() {
  try {
    const tab = await queryActiveTab();
    if (!tab?.id || !tab.url) return null;
    const url = new URL(tab.url);
    if (url.protocol !== 'https:' && url.protocol !== 'http:') return null;
    return { tabId: tab.id, origin: url.origin, host: url.host };
  } catch (e) {
    return null;
  }
}

async function fillInPage(target, code) {
  try {
    const response = await sendTabMessage(target.tabId, {
      type: 'FILL_CODE',
      code,
      origin: target.origin
    });
    return response?.filled === true;
  } catch (e) {
    return false;
  }
}

async function updateStatus() {
  const contentEl = document.getElementById('content');

  try {
    const fillTarget = await activeFillTarget();
    const response = await sendRuntimeMessage({ type: 'GET_ALL_CODES' });
    const codes = response?.codes || [];

    // Filter to codes within last 15 minutes
    const recentCodes = codes.filter(c => (Date.now() - c.timestamp) < FIFTEEN_MINUTES);

    if (recentCodes.length === 0) {
      contentEl.innerHTML = `
        <div class="no-code">
          <div class="spinner"></div>
          <div>Waiting for codes from Google Voice...</div>
        </div>
      `;
      return;
    }

    // Primary (most recent) code
    const primary = recentCodes[0];
    const olderCodes = recentCodes.slice(1, 3); // Up to 2 older codes

    let html = `
      <div class="primary-code">
        <div class="code-display">${primary.code}</div>
        <div class="code-meta">
          ${primary.source ? `From: ${escapeHtml(primary.source)} · ` : ''}${getTimeAgo(primary.timestamp)}
        </div>
        ${fillTarget ? `<button class="fill-btn">Fill on ${escapeHtml(fillTarget.host)}</button>` : ''}
        <button class="copy-btn" data-code="${primary.code}">Copy Code</button>
      </div>
    `;

    if (olderCodes.length > 0) {
      html += `<div class="older-codes">
        <div class="older-codes-label">Recent codes</div>`;

      for (const code of olderCodes) {
        html += `
          <div class="older-code" data-code="${code.code}">
            <span class="code-value">${code.code}</span>
            <div class="code-info">
              ${code.source ? `<div class="code-source">${escapeHtml(code.source)}</div>` : ''}
              <div class="code-time">${getTimeAgo(code.timestamp)}</div>
            </div>
          </div>
        `;
      }

      html += `</div>`;
    }

    contentEl.innerHTML = html;

    const fillBtn = contentEl.querySelector('.fill-btn');
    if (fillBtn && fillTarget) {
      fillBtn.addEventListener('click', async () => {
        const filled = await fillInPage(fillTarget, primary.code);
        if (filled) {
          window.close();
          return;
        }
        fillBtn.textContent = 'No code field found';
      });
    }

    // Add click handlers
    contentEl.querySelectorAll('[data-code]').forEach(el => {
      el.addEventListener('click', async () => {
        const code = el.dataset.code;
        await navigator.clipboard.writeText(code);

        // Visual feedback
        if (el.classList.contains('copy-btn')) {
          const originalText = el.textContent;
          el.textContent = 'Copied!';
          el.style.background = '#2e7d32';
          setTimeout(() => {
            el.textContent = originalText;
            el.style.background = '';
          }, 1500);
        } else {
          // For older code items
          el.style.background = '#c8e6c9';
          setTimeout(() => {
            el.style.background = '';
          }, 500);
        }
      });
    });

  } catch (err) {
    console.error('Error getting status:', err);
    contentEl.innerHTML = `
      <div class="no-code">
        <div>Error loading codes</div>
      </div>
    `;
  }
}

function getTimeAgo(timestamp) {
  if (!timestamp) return '';
  const seconds = Math.floor((Date.now() - timestamp) / 1000);

  if (seconds < 5) return 'Just now';
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 120) return '1 min ago';
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min ago`;
  return 'Over an hour ago';
}

function escapeHtml(text) {
  const div = document.createElement('div');
  div.textContent = text;
  return div.innerHTML;
}

// Update on load
updateStatus();

// Refresh every 3 seconds
setInterval(updateStatus, 3000);
