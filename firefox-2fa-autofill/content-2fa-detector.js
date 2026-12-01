// Cross-browser compatibility: use browser.* when available, fallback to chrome.*
const hasBrowserNamespace = typeof browser !== 'undefined';
const browserAPI = hasBrowserNamespace ? browser : chrome;

// Content script for detecting 2FA input fields and filling a code chosen in the popup.
// Codes never enter this script until the user clicks Fill in the extension popup, and
// nothing here writes them into the page except the fill itself: the page's DOM is shared
// with page scripts, so anything rendered there is readable by the site.

console.log('[2FA Autofill] 2FA detector loaded on:', window.location.hostname);

let lastFocusedField = null;

// Attributes/patterns that indicate a 2FA/OTP input field
const OTP_INDICATORS = {
  names: [
    'otp', 'code', 'verification', 'verify', 'token', 'pin', 'mfa', '2fa',
    'one-time', 'onetime', 'passcode', 'security-code', 'auth-code',
    'sms-code', 'totp', 'tfa'
  ],
  autocomplete: ['one-time-code', 'otp'],
  classPatterns: [
    /otp/i, /code/i, /verify/i, /token/i, /pin/i, /mfa/i, /2fa/i,
    /digit/i, /passcode/i
  ]
};

// Check if an input element looks like a 2FA field
function is2FAField(input) {
  if (!input || input.tagName !== 'INPUT') return false;
  if (input.type === 'hidden' || input.disabled || input.readOnly) return false;
  if (input.value && input.value.length >= 4) return false;

  const inputType = input.type?.toLowerCase();
  const inputMode = input.inputMode?.toLowerCase();
  const autocomplete = input.autocomplete?.toLowerCase() || '';

  if (OTP_INDICATORS.autocomplete.some(ac => autocomplete.includes(ac))) {
    return true;
  }

  const name = (input.name || '').toLowerCase();
  const id = (input.id || '').toLowerCase();
  const placeholder = (input.placeholder || '').toLowerCase();
  const ariaLabel = (input.getAttribute('aria-label') || '').toLowerCase();
  const textToCheck = `${name} ${id} ${placeholder} ${ariaLabel}`;

  if (OTP_INDICATORS.names.some(indicator => textToCheck.includes(indicator))) {
    return true;
  }

  const className = input.className || '';
  if (OTP_INDICATORS.classPatterns.some(pattern => pattern.test(className))) {
    return true;
  }

  const maxLength = parseInt(input.maxLength, 10);
  if (maxLength >= 4 && maxLength <= 8) {
    if (inputType === 'tel' || inputType === 'number' || inputMode === 'numeric') {
      return true;
    }
  }

  const parent = input.closest('form, div, section');
  if (parent) {
    const parentText = parent.textContent?.toLowerCase() || '';
    const verificationKeywords = [
      'verification code', 'enter code', 'enter the code',
      'security code', 'one-time', 'otp', '2-step', 'two-step',
      'sent to your phone', 'sent a code', 'text message'
    ];
    if (verificationKeywords.some(kw => parentText.includes(kw))) {
      if (inputType === 'text' || inputType === 'tel' || inputType === 'number' || !inputType) {
        return true;
      }
    }
  }

  return false;
}

// Find all 2FA input fields on the page
function find2FAFields() {
  const inputs = document.querySelectorAll('input');
  const otpFields = [];
  inputs.forEach(input => {
    if (is2FAField(input)) {
      otpFields.push(input);
    }
  });
  return otpFields;
}

// Fill a code into a field
function fillCode(field, code) {
  if (!field || !code) return false;

  field.focus();

  const maxLength = parseInt(field.maxLength, 10);

  // Single field for full code (maxLength is -1 when the attribute is absent)
  if (isNaN(maxLength) || maxLength <= 0 || maxLength >= code.length) {
    field.value = code;
    field.dispatchEvent(new Event('input', { bubbles: true }));
    field.dispatchEvent(new Event('change', { bubbles: true }));
    field.dispatchEvent(new KeyboardEvent('keyup', { bubbles: true }));
    console.log('[2FA Autofill] Filled code into field');
    return true;
  }

  // Split input (one digit per field)
  if (maxLength === 1) {
    return fillSplitCode(field, code);
  }

  return false;
}

// Handle split OTP inputs
function fillSplitCode(firstField, code) {
  const parent = firstField.closest('form, div');
  if (!parent) return false;

  const inputs = parent.querySelectorAll('input[maxlength="1"]');
  if (inputs.length === 0) return false;

  let filled = 0;
  inputs.forEach((input, index) => {
    if (index < code.length) {
      input.value = code[index];
      input.dispatchEvent(new Event('input', { bubbles: true }));
      input.dispatchEvent(new Event('change', { bubbles: true }));
      filled++;
    }
  });

  console.log('[2FA Autofill] Filled', filled, 'split input fields');
  return filled > 0;
}

// Pick the field to fill: the 2FA field the user last focused, else the first one found
function fillTarget() {
  if (lastFocusedField && lastFocusedField.isConnected && is2FAField(lastFocusedField)) {
    return lastFocusedField;
  }
  if (is2FAField(document.activeElement)) return document.activeElement;
  return find2FAFields()[0] || null;
}

document.addEventListener('focusin', (e) => {
  if (is2FAField(e.target)) lastFocusedField = e.target;
});

// The popup sends FILL_CODE after the user clicks Fill. It names the origin it showed the
// user; a tab that has since navigated elsewhere must not receive the code.
browserAPI.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (message?.type !== 'FILL_CODE') return false;

  const fromExtension = sender?.id === browserAPI.runtime.id;
  const sameOrigin = message.origin === window.location.origin;
  const validCode = typeof message.code === 'string' && /^\d{4,8}$/.test(message.code);
  if (!fromExtension || !sameOrigin || !validCode) {
    sendResponse({ filled: false, error: 'refused' });
    return false;
  }

  const field = fillTarget();
  sendResponse({ filled: field ? fillCode(field, message.code) : false });
  return false;
});
