# Google Voice 2FA Autofill

A browser extension that monitors Google Voice for SMS verification codes and helps autofill them on websites.

Works on **Firefox**, **Chrome/Chromium**, and **Safari**.

## Features

- **Monitors Google Voice** for incoming SMS messages containing 2FA codes
- **Smart code detection** - requires verification keywords to avoid false positives
- **Toolbar popup** - shows available codes; websites never see them until you fill one
- **Source identification** - extracts sender name from message or contact
- **Multiple code history** - keeps recent codes (last 15 minutes) for reference
- **Click to fill** - the popup's Fill button fills the code into the current page's 2FA field

## How It Works

1. Keep Google Voice open in a browser tab
2. When you receive a verification SMS, the extension detects and extracts the code
3. Navigate to a website requiring 2FA
4. Click the extension icon in the toolbar
5. Click **Fill on <site>** to fill the latest code into the page's code field

Codes stay inside the extension. The script that runs on websites only detects code fields;
it never renders codes into the page, and the background script releases codes only to the
extension's own pages. A code reaches a website only when you click Fill (or paste it), and
only if the tab is still on the origin the button named.

## Installation

### Firefox

1. Open Firefox and go to `about:debugging`
2. Click **"This Firefox"** in the sidebar
3. Click **"Load Temporary Add-on..."**
4. Select `manifest.json` from this folder

### Chrome / Chromium / Edge

1. First, use the Chrome manifest:
   ```bash
   cp manifest_chrome.json manifest.json
   ```
2. Open Chrome and go to `chrome://extensions`
3. Enable **"Developer mode"** (toggle in top right)
4. Click **"Load unpacked"**
5. Select this extension folder

### Safari (macOS)

1. Run the helper script:
   ```bash
   ./build-safari.sh
   ```
   Optional: pass a custom output directory:
   ```bash
   ./build-safari.sh /path/to/output-dir
   ```
2. Alternatively, switch to the Safari manifest and convert manually:
   ```bash
   cp manifest_safari.json manifest.json
   ```
3. Convert the WebExtension to a Safari project:
   ```bash
   xcrun safari-web-extension-converter . --project-location ./safari --copy-resources --no-open
   ```
4. Open `safari/Google Voice 2FA Autofill.xcodeproj` in Xcode
5. In Xcode, build and run the extension target
6. In Safari, enable the extension in **Settings > Extensions**

The helper stages Safari resources in a temporary directory and leaves the active
manifest unchanged. Native Safari build and browser acceptance remain manual.

## Usage

1. **Open Google Voice** - Navigate to [voice.google.com](https://voice.google.com) and ensure you're logged in
2. **Keep the tab open** - The extension monitors this tab for new messages
3. **Request a 2FA code** - On any website that sends SMS verification
4. **Open the extension popup** - Click the toolbar icon on the code entry page
5. **Click to fill** - Click **Fill on <site>**, or copy the code and paste it

### Extension Popup

Click the extension icon in your toolbar to:
- See the most recent code (large, easy to copy)
- Fill the most recent code into the current page
- View older codes from the last 15 minutes
- Copy codes manually

## Supported Code Formats

The extension detects codes in messages containing keywords like:
- "verification code", "security code", "OTP"
- "your code is", "enter code", "use code"
- Google-style `G-123456` format

## File Structure

```
├── manifest.json           # Active manifest (Firefox V2 by default)
├── manifest_firefox.json   # Firefox Manifest V2
├── manifest_chrome.json    # Chrome Manifest V3
├── manifest_safari.json    # Safari Manifest V2
├── build-safari.sh         # Safari converter helper script
├── background.js           # Coordinates between tabs, stores codes
├── content-google-voice.js # Monitors Google Voice for SMS codes
├── content-2fa-detector.js # Detects 2FA fields, fills a code chosen in the popup
├── popup.html/js           # Extension popup UI
├── icon.svg                # Extension icon
└── test-2fa.html           # Test page for development
```

## Development

### Testing

1. Load the extension (see Installation)
2. Open `test-2fa.html` in your browser
3. Open Google Voice in another tab
4. Send a test SMS to your Google Voice number:
   > Your verification code is 123456
5. Open the extension popup on the test page and click **Fill**

Run API compatibility tests with `node --test test-browser-compat.js test_patterns.js`.
Generated Safari projects belong in `safari/` and are ignored by Git.

### Debugging

Open the browser's Developer Tools console to see logs prefixed with `[2FA Autofill]`:
- On Google Voice tab: shows detected codes
- On other sites: shows detected 2FA fields

### Switching Between Browsers

```bash
# For Firefox (default)
cp manifest_firefox.json manifest.json

# For Chrome/Chromium
cp manifest_chrome.json manifest.json

# For Safari
cp manifest_safari.json manifest.json
```

## Privacy

- **No external servers** - All processing happens locally in your browser
- **No data collection** - Codes are stored temporarily in browser memory only
- **Auto-expiry** - Codes are automatically cleared after 15 minutes
- **Minimal permissions** - Only requests access to Google Voice and active tab

## Limitations

- Requires Google Voice tab to be open (doesn't work with notifications alone)
- Some websites with non-standard input fields may not be detected
- Code detection requires standard 2FA message formats

## License

MIT License - see [LICENSE](LICENSE)

## Manifest Files

- `manifest.json` — Default Firefox MV2 manifest (used for development)
- `manifest_firefox.json` — Firefox-specific MV2 manifest
- `manifest_chrome.json` — Chrome MV3 manifest (service worker)

To build for Chrome, copy `manifest_chrome.json` to `manifest.json` before packaging.
