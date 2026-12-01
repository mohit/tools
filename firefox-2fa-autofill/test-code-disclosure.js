const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

// Synthetic codes. These are not credentials.
const STORED = '135790';
const PUSHED = '246801';

// Shape of runtime.MessageSender for a content script on a web page.
// Chrome documents that `tab` is set for content scripts and that `url` is the
// page URL (https://developer.chrome.com/docs/extensions/reference/api/runtime).
function webSender(tabId, pageUrl) {
  const origin = new URL(pageUrl).origin;
  return {
    id: 'extensionidexample',
    url: pageUrl,
    origin,
    frameId: 0,
    tab: { id: tabId, url: pageUrl },
  };
}

function popupSender(scheme) {
  const origin = `${scheme}://extensionidexample`;
  return {
    id: 'extensionidexample',
    url: `${origin}/popup.html`,
    origin,
  };
}

function loadBackground(promiseAPI) {
  let onMessage;
  const sent = [];
  const stored = {};
  const api = {
    runtime: {
      onMessage: { addListener(fn) { onMessage = fn; } },
    },
    tabs: {
      onRemoved: { addListener() {} },
      sendMessage(tabId, message, callback) {
        sent.push({ tabId, message });
        if (callback) callback();
        else return Promise.resolve();
      },
    },
    storage: {
      local: {
        get(key, callback) {
          const value = {};
          if (Object.prototype.hasOwnProperty.call(stored, key)) value[key] = stored[key];
          if (callback) callback(value);
          else return Promise.resolve(value);
        },
        set(data, callback) {
          Object.assign(stored, data);
          if (callback) callback();
          else return Promise.resolve();
        },
      },
    },
  };
  const context = {
    console: { log() {}, error() {} },
    setInterval() {},
    Date,
  };
  context[promiseAPI ? 'browser' : 'chrome'] = api;
  vm.runInNewContext(
    fs.readFileSync(path.join(__dirname, 'background.js'), 'utf8'),
    context,
    { filename: 'background.js' }
  );
  return {
    sent,
    stored,
    send(message, sender) {
      let response;
      let responded = false;
      onMessage(message, sender, (value) => {
        response = value;
        responded = true;
      });
      return { response, responded };
    },
  };
}

function discloses(response, code) {
  return JSON.stringify(response ?? null).includes(code);
}

async function boot(promiseAPI) {
  const app = loadBackground(promiseAPI);
  await new Promise(setImmediate);
  return app;
}

for (const promiseAPI of [false, true]) {
  const apiName = promiseAPI ? 'browser' : 'chrome';

  test(`${apiName} API does not return stored codes to a web content script`, async () => {
    const app = await boot(promiseAPI);
    const voice = webSender(7, 'http://voice.google.com/u/0/messages');
    const attacker = webSender(42, 'https://evil.example/login');
    app.send({
      type: 'NEW_CODE',
      code: STORED,
      source: 'Example Bank',
      timestamp: Date.now(),
    }, voice);

    const leaks = [];
    for (const type of ['GET_ALL_CODES', 'REQUEST_CODE', 'GET_STATUS']) {
      const { response } = app.send({ type }, attacker);
      if (discloses(response, STORED)) {
        leaks.push(`${type} disclosed ${STORED} to ${attacker.url}: ${JSON.stringify(response)}`);
      }
    }
    assert.deepEqual(leaks, [], leaks.join('\n'));
  });

  test(`${apiName} API does not queue a web tab for a later code push`, async () => {
    const app = await boot(promiseAPI);
    const attacker = webSender(42, 'https://evil.example/login');
    app.send({ type: 'REQUEST_CODE' }, attacker);
    app.send({
      type: 'NEW_CODE',
      code: PUSHED,
      source: 'Example Bank',
      timestamp: Date.now(),
    }, webSender(7, 'http://voice.google.com/u/0/messages'));
    await new Promise(setImmediate);
    const leaked = app.sent.filter(entry =>
      entry.tabId === attacker.tab.id && JSON.stringify(entry.message).includes(PUSHED)
    );
    assert.deepEqual(leaked, []);
  });

  test(`${apiName} API still returns stored codes to the extension popup`, async () => {
    const app = await boot(promiseAPI);
    app.send({
      type: 'NEW_CODE',
      code: STORED,
      source: 'Example Bank',
      timestamp: Date.now(),
    }, webSender(7, 'http://voice.google.com/u/0/messages'));

    for (const scheme of ['chrome-extension', 'moz-extension', 'safari-web-extension']) {
      const { response } = app.send({ type: 'GET_ALL_CODES' }, popupSender(scheme));
      assert.equal(
        discloses(response, STORED),
        true,
        `popup (${scheme}) should still be able to read a stored code`
      );
    }
  });
}
