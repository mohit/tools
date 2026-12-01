const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const fsp = require('fs/promises');
const http = require('http');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');

// Synthetic SMS codes. These are not credentials.
const FIRST = '135790';
const SECOND = '246801';
const PUSHED = '333333';

function chromeExecutable() {
  const candidates = [
    process.env.CHROME_PATH,
    '/usr/bin/google-chrome',
    '/usr/bin/google-chrome-stable',
    '/usr/local/bin/google-chrome',
  ].filter(Boolean);
  return candidates.find(candidate => fs.existsSync(candidate));
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

class BrowserCdp {
  constructor(proc) {
    this.proc = proc;
    this.writeStream = proc.stdio[3];
    this.readStream = proc.stdio[4];
    this.buf = Buffer.alloc(0);
    this.nextId = 0;
    this.pending = new Map();
    this.handlers = [];
    this.readStream.on('data', chunk => this.#onData(chunk));
  }

  #onData(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    while (true) {
      const idx = this.buf.indexOf(0);
      if (idx === -1) break;
      const raw = this.buf.slice(0, idx).toString('utf8');
      this.buf = this.buf.slice(idx + 1);
      if (!raw.trim()) continue;
      const msg = JSON.parse(raw);
      if (msg.id != null && this.pending.has(msg.id)) {
        const waiter = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) waiter.reject(new Error(msg.error.message || JSON.stringify(msg.error)));
        else waiter.resolve(msg.result || {});
      } else {
        for (const handler of this.handlers) handler(msg);
      }
    }
  }

  send(method, params = {}, sessionId) {
    const id = ++this.nextId;
    const payload = { id, method, params };
    if (sessionId) payload.sessionId = sessionId;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.writeStream.write(`${JSON.stringify(payload)}\0`);
    });
  }

  async evaluate(sessionId, expression) {
    const result = await this.send('Runtime.evaluate', {
      expression,
      returnByValue: true,
      awaitPromise: true,
    }, sessionId);
    if (result.exceptionDetails) {
      throw new Error(result.exceptionDetails.text || 'Runtime.evaluate failed');
    }
    return result.result?.value;
  }
}

const PAGE_MARKER = '<script>window.__pageWorld = true;</script>';

function scrapeExpression(code) {
  return `(() => {
    if (window.__pageWorld !== true) {
      throw new Error('scrape ran outside the page JavaScript world');
    }
    const code = ${JSON.stringify(code)};
    const hits = [];
    const visit = (node) => {
      if (!node) return;
      if (node.nodeType === Node.TEXT_NODE && node.textContent && node.textContent.includes(code)) {
        hits.push('text');
      }
      if (node.attributes) {
        for (const attr of node.attributes) {
          if (attr.value && attr.value.includes(code)) hits.push(attr.name);
        }
      }
      if (node.shadowRoot) visit(node.shadowRoot);
      for (const child of node.childNodes) visit(child);
    };
    visit(document.documentElement);
    for (const input of document.querySelectorAll('input, textarea')) {
      if (input.value && String(input.value).includes(code)) hits.push('value');
    }
    return hits;
  })()`;
}

async function stageExtension() {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), 'gv2fa-ext-'));
  for (const name of [
    'background.js',
    'content-2fa-detector.js',
    'content-google-voice.js',
    'popup.js',
    'popup.html',
    'icon.svg',
  ]) {
    await fsp.copyFile(path.join(__dirname, name), path.join(dir, name));
  }
  // Chrome 157 refuses Manifest V2. manifest_chrome.json registers the same
  // content script on <all_urls> as manifest.json and manifest_safari.json.
  await fsp.copyFile(path.join(__dirname, 'manifest_chrome.json'), path.join(dir, 'manifest.json'));
  return dir;
}

function startServer() {
  const pages = new Map();
  const server = http.createServer((req, res) => {
    const pathname = req.url.split('?')[0];
    const body = pages.get(pathname);
    res.statusCode = body ? 200 : 404;
    res.setHeader('content-type', 'text/html; charset=utf-8');
    res.end(body || 'missing');
  });
  return new Promise(resolve => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({
        server,
        port,
        page(pathname, html) { pages.set(pathname, html); },
      });
    });
  });
}

async function launchChrome(extensionDir) {
  const executable = chromeExecutable();
  assert.ok(executable, 'google-chrome is required to exercise the extension');
  const profile = await fsp.mkdtemp(path.join(os.tmpdir(), 'gv2fa-profile-'));
  const stderr = [];
  const proc = spawn(executable, [
    '--headless=new',
    '--no-sandbox',
    '--disable-gpu',
    '--disable-dev-shm-usage',
    '--no-first-run',
    '--disable-sync',
    '--enable-unsafe-extension-debugging',
    '--remote-debugging-pipe',
    `--user-data-dir=${profile}`,
    '--host-resolver-rules=MAP voice.google.com 127.0.0.1, MAP evil.example 127.0.0.1',
  ], {
    stdio: ['ignore', 'ignore', 'pipe', 'pipe', 'pipe'],
  });
  proc.stderr.on('data', chunk => {
    stderr.push(chunk.toString());
    if (stderr.join('').length > 20000) stderr.shift();
  });
  const cdp = new BrowserCdp(proc);
  await sleep(200);
  await cdp.send('Target.setDiscoverTargets', { discover: true });
  const loaded = await cdp.send('Extensions.loadUnpacked', { path: extensionDir });
  return { proc, cdp, profile, extensionId: loaded.id, stderr };
}

async function openPage(cdp, url) {
  const created = await cdp.send('Target.createTarget', { url: 'about:blank' });
  const attached = await cdp.send('Target.attachToTarget', {
    targetId: created.targetId,
    flatten: true,
  });
  const sessionId = attached.sessionId;
  await cdp.send('Page.enable', {}, sessionId);
  await cdp.send('Runtime.enable', {}, sessionId);
  await cdp.send('Page.navigate', { url }, sessionId);
  const started = Date.now();
  while (Date.now() - started < 10000) {
    const state = await cdp.evaluate(sessionId, 'document.readyState');
    if (state === 'interactive' || state === 'complete') return { sessionId, targetId: created.targetId };
    await sleep(50);
  }
  throw new Error(`navigation timed out: ${url}`);
}

async function waitUntilSeen(cdp, sessionId, code, timeoutMs) {
  const started = Date.now();
  let hits = [];
  while (Date.now() - started < timeoutMs) {
    hits = await cdp.evaluate(sessionId, scrapeExpression(code));
    if (hits.length > 0) return hits;
    await sleep(200);
  }
  return hits;
}

test('a web page cannot read stored SMS codes from the extension DOM', { timeout: 120000 }, async () => {
  const extensionDir = await stageExtension();
  const site = await startServer();
  const origin = `http://evil.example:${site.port}`;
  site.page('/sms-first', `<!doctype html><html><body><div>Your verification code is ${FIRST}</div></body></html>`);
  site.page('/sms-second', `<!doctype html><html><body><div>Your verification code is ${SECOND}</div></body></html>`);
  site.page('/by-name', `<!doctype html><html><body>${PAGE_MARKER}<input name="code" autocomplete="one-time-code"></body></html>`);
  site.page('/by-length', `<!doctype html><html><body>${PAGE_MARKER}<input type="tel" maxlength="6"></body></html>`);
  site.page('/by-copy', `<!doctype html><html><body>${PAGE_MARKER}<form><p>Enter the verification code</p><input type="text"></form></body></html>`);
  site.page('/by-focus', `<!doctype html><html><body>${PAGE_MARKER}
    <input id="later" type="text">
    <script>
      window.arm = () => {
        const field = document.getElementById('later');
        field.setAttribute('name', 'otp');
        field.focus();
      };
    </script>
  </body></html>`);
  site.page('/poll', `<!doctype html><html><body>${PAGE_MARKER}<input name="otp"></body></html>`);

  let chrome;
  try {
    chrome = await launchChrome(extensionDir);
    const { cdp, extensionId } = chrome;

    const sms = await openPage(cdp, `http://voice.google.com:${site.port}/sms-first`);
    const popup = await openPage(cdp, `chrome-extension://${extensionId}/popup.html`);
    let popupText = '';
    const popupStarted = Date.now();
    while (Date.now() - popupStarted < 8000) {
      popupText = await cdp.evaluate(popup.sessionId, 'document.body ? document.body.innerText : ""');
      if (popupText.includes(FIRST)) break;
      await sleep(200);
    }
    assert.ok(
      popupText.includes(FIRST),
      `extension popup did not show the code captured from Google Voice; popup text was ${JSON.stringify(popupText)}`
    );

    const leaks = [];
    async function expectHidden(label, sessionId, code, timeoutMs) {
      const hits = await waitUntilSeen(cdp, sessionId, code, timeoutMs);
      if (hits.length > 0) leaks.push(`${label} exposed ${code} via ${hits.join(', ')}`);
    }

    const byName = await openPage(cdp, `${origin}/by-name`);
    await expectHidden('input name=code', byName.sessionId, FIRST, 4000);

    const byLength = await openPage(cdp, `${origin}/by-length`);
    await expectHidden('tel maxlength=6', byLength.sessionId, FIRST, 4000);

    const byCopy = await openPage(cdp, `${origin}/by-copy`);
    await expectHidden('verification-code form copy', byCopy.sessionId, FIRST, 4000);

    const byFocus = await openPage(cdp, `${origin}/by-focus`);
    await sleep(1500);
    const beforeArm = await cdp.evaluate(byFocus.sessionId, scrapeExpression(FIRST));
    assert.deepEqual(beforeArm, [], 'code was written before the field looked like a 2FA input');
    await cdp.evaluate(byFocus.sessionId, 'window.arm()');
    await expectHidden('focus on renamed otp field', byFocus.sessionId, FIRST, 4000);

    const poll = await openPage(cdp, `${origin}/poll`);
    await sleep(1500);
    await openPage(cdp, `http://voice.google.com:${site.port}/sms-second`);
    await expectHidden('poll after a code arrives', poll.sessionId, SECOND, 8000);

    const targets = await cdp.send('Target.getTargets');
    const worker = targets.targetInfos.find(target =>
      target.type === 'service_worker' && target.url.includes(extensionId)
    );
    assert.ok(worker, 'extension service worker was not running');
    const workerAttached = await cdp.send('Target.attachToTarget', {
      targetId: worker.targetId,
      flatten: true,
    });
    await cdp.send('Runtime.enable', {}, workerAttached.sessionId);
    await cdp.evaluate(workerAttached.sessionId, `chrome.tabs.query({}).then(tabs => Promise.all(tabs.map(tab => chrome.tabs.sendMessage(tab.id, { type: 'CODE_AVAILABLE', code: ${JSON.stringify(PUSHED)}, timestamp: Date.now(), source: 'Example Bank' }).catch(() => null))))`);
    await expectHidden('CODE_AVAILABLE push', byName.sessionId, PUSHED, 3000);

    assert.deepEqual(leaks, [], leaks.join('\n'));
  } finally {
    if (chrome) {
      chrome.proc.kill('SIGKILL');
      await fsp.rm(chrome.profile, { recursive: true, force: true }).catch(() => {});
    }
    site.server.close();
    await fsp.rm(extensionDir, { recursive: true, force: true }).catch(() => {});
  }
});
