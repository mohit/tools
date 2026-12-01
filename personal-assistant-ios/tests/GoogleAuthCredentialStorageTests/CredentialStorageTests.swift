import Foundation
import FoundationNetworking
import AuthenticationServices
import Security

/// Placeholder token material. These strings are invented for the test.
let placeholderAccessToken = "placeholder-access-token"
let placeholderRefreshToken = "placeholder-refresh-token"
let placeholderRefreshedAccessToken = "placeholder-refreshed-access-token"
let placeholderDefaultsRefreshToken = "placeholder-refresh-token-from-defaults"
let placeholderAuthCode = "placeholder-auth-code"
let placeholderEmail = "alex.example@example.com"

let tokenMarkers = [placeholderAccessToken, placeholderRefreshToken, placeholderRefreshedAccessToken]

final class LocalOAuthProtocol: URLProtocol {
    static let lock = NSLock()
    static var requests: [(url: URL, body: String)] = []

    override class func canInit(with request: URLRequest) -> Bool {
        guard let scheme = request.url?.scheme?.lowercased() else { return false }
        return scheme == "https" || scheme == "http"
    }

    override class func canonicalRequest(for request: URLRequest) -> URLRequest {
        request
    }

    override func startLoading() {
        let url = request.url ?? URL(string: "https://invalid.example/")!
        let body = bodyString(request)
        Self.lock.lock()
        Self.requests.append((url, body))
        Self.lock.unlock()

        let payload: Data
        if url.host == "oauth2.googleapis.com" {
            payload = tokenPayload(for: body)
        } else if url.host == "www.googleapis.com", url.path.contains("userinfo") {
            payload = Data(#"{"email":"alex.example@example.com"}"#.utf8)
        } else {
            client?.urlProtocol(self, didFailWithError: URLError(.unsupportedURL))
            return
        }

        let response = HTTPURLResponse(
            url: url,
            statusCode: 200,
            httpVersion: "HTTP/1.1",
            headerFields: ["Content-Type": "application/json"]
        )!
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
        client?.urlProtocol(self, didLoad: payload)
        client?.urlProtocolDidFinishLoading(self)
    }

    override func stopLoading() {}

    private func bodyString(_ request: URLRequest) -> String {
        if let body = request.httpBody, let text = String(data: body, encoding: .utf8) {
            return text
        }
        return ""
    }

    private func tokenPayload(for body: String) -> Data {
        let fields = formFields(body)
        if fields["grant_type"] == "refresh_token" {
            let json = #"{"access_token":"\#(placeholderRefreshedAccessToken)","token_type":"Bearer"}"#
            return Data(json.utf8)
        }
        let json = #"{"access_token":"\#(placeholderAccessToken)","refresh_token":"\#(placeholderRefreshToken)","token_type":"Bearer"}"#
        return Data(json.utf8)
    }
}

func formFields(_ body: String) -> [String: String] {
    var fields: [String: String] = [:]
    for pair in body.split(separator: "&") {
        let parts = pair.split(separator: "=", maxSplits: 1).map(String.init)
        if parts.count == 2 {
            fields[parts[0]] = parts[1]
        }
    }
    return fields
}

func pump(until condition: @escaping () -> Bool, timeout: TimeInterval) {
    let deadline = Date().addingTimeInterval(timeout)
    while !condition() && Date() < deadline {
        RunLoop.current.run(mode: .default, before: Date().addingTimeInterval(0.05))
    }
}

func recordedRequests() -> [(url: URL, body: String)] {
    LocalOAuthProtocol.lock.lock()
    let copy = LocalOAuthProtocol.requests
    LocalOAuthProtocol.lock.unlock()
    return copy
}

func tokenRequests() -> [(url: URL, body: String)] {
    recordedRequests().filter { $0.url.host == "oauth2.googleapis.com" }
}

func preferencesFiles(containing marker: String) -> [String] {
    let roots = [
        ProcessInfo.processInfo.environment["XDG_CONFIG_HOME"],
        ProcessInfo.processInfo.environment["HOME"]
    ].compactMap { $0 }.map { URL(fileURLWithPath: $0, isDirectory: true) }
    var hits: [String] = []
    let needle = Data(marker.utf8)
    for root in roots {
        guard let enumerator = FileManager.default.enumerator(at: root, includingPropertiesForKeys: [.isRegularFileKey]) else {
            continue
        }
        for case let url as URL in enumerator {
            let isFile = (try? url.resourceValues(forKeys: [.isRegularFileKey]).isRegularFile) ?? false
            guard isFile, let data = try? Data(contentsOf: url), data.range(of: needle) != nil else {
                continue
            }
            hits.append(url.path)
        }
    }
    return Array(Set(hits)).sorted()
}

func defaultsHold(_ marker: String) -> Bool {
    let snapshot = UserDefaults.standard.dictionaryRepresentation()
    for (key, value) in snapshot {
        if key.contains(marker) || String(describing: value).contains(marker) {
            return true
        }
    }
    return false
}

func flushPreferences() {
    UserDefaults.standard.synchronize()
}

struct Check {
    var failures: [String] = []
    mutating func expect(_ condition: Bool, _ message: String) {
        if !condition {
            failures.append(message)
        }
    }
}

func thisDeviceOnly(_ value: Any?) -> Bool {
    let allowed: Set<String> = [
        text(kSecAttrAccessibleWhenUnlockedThisDeviceOnly),
        text(kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly),
        text(kSecAttrAccessibleWhenPasscodeSetThisDeviceOnly)
    ]
    guard let text = value as? String ?? (value as? NSString).map({ $0 as String }) else {
        return false
    }
    return allowed.contains(text)
}

func expectTokensInKeychain(_ check: inout Check, markers: [String]) {
    for marker in markers {
        let stored = KeychainTokenStore.itemsHolding(utf8: marker)
        check.expect(!stored.isEmpty, "\(marker) was not stored with SecItemAdd")
        for item in stored {
            check.expect(
                thisDeviceOnly(item[text(kSecAttrAccessible)]),
                "\(marker) was stored without a this-device-only accessibility value"
            )
        }
    }
}

func installCallback() {
    ASWebAuthenticationSession.callbackURL = URL(string: "example://oauth2redirect?code=\(placeholderAuthCode)")
}

func signInAndWaitForTokenExchange() {
    installCallback()
    GoogleAuthService.shared.signIn()
    pump(until: { tokenRequests().count >= 1 }, timeout: 3)
    pump(until: { false }, timeout: 0.3)
    flushPreferences()
}

func testSignInDoesNotLeaveTokensInUserDefaults() {
    var check = Check()
    signInAndWaitForTokenExchange()

    let authorizationURL = ASWebAuthenticationSession.lastAuthorizationURL
    let challenge = URLComponents(url: authorizationURL ?? URL(string: "https://invalid.example/")!, resolvingAgainstBaseURL: false)?
        .queryItems?
        .first { $0.name == "code_challenge" }?
        .value ?? ""
    check.expect(!challenge.isEmpty, "authorization URL has no code_challenge parameter")

    let exchanges = tokenRequests().filter { formFields($0.body)["grant_type"] == "authorization_code" }
    check.expect(!exchanges.isEmpty, "authorization-code token request was not sent")
    for exchange in exchanges {
        let fields = formFields(exchange.body)
        check.expect(fields["client_secret"] == nil, "token request included a client_secret parameter")
        check.expect(!(fields["code_verifier"] ?? "").isEmpty, "token request has no code_verifier parameter")
    }

    for marker in [placeholderAccessToken, placeholderRefreshToken] {
        check.expect(!defaultsHold(marker), "UserDefaults contains \(marker) after sign-in")
        let files = preferencesFiles(containing: marker)
        check.expect(files.isEmpty, "plaintext preferences file contains \(marker): \(files.joined(separator: ", "))")
    }
    expectTokensInKeychain(&check, markers: [placeholderAccessToken, placeholderRefreshToken])
    report("testSignInDoesNotLeaveTokensInUserDefaults", check)
}

func testRefreshGrantDoesNotReadUserDefaults() {
    var check = Check()
    UserDefaults.standard.set(placeholderDefaultsRefreshToken, forKey: "googleRefreshToken")
    flushPreferences()
    GoogleAuthService.shared.refreshToken()
    pump(until: { !tokenRequests().isEmpty }, timeout: 1)
    pump(until: { false }, timeout: 0.2)

    let requests = tokenRequests()
    check.expect(requests.isEmpty, "refreshToken() sent a token request using a refresh token that existed only in UserDefaults")
    for request in requests {
        let fields = formFields(request.body)
        check.expect(fields["refresh_token"] != placeholderDefaultsRefreshToken, "refresh request carried the UserDefaults refresh token")
        check.expect(fields["client_secret"] == nil, "refresh request included a client_secret parameter")
    }
    report("testRefreshGrantDoesNotReadUserDefaults", check)
}

func testRefreshedAccessTokenIsNotWrittenToUserDefaults() {
    var check = Check()
    signInAndWaitForTokenExchange()
    let before = tokenRequests().count
    GoogleAuthService.shared.refreshToken()
    pump(until: { tokenRequests().count > before }, timeout: 3)
    pump(until: { false }, timeout: 0.3)
    flushPreferences()

    let refreshes = tokenRequests().dropFirst(before).filter { formFields($0.body)["grant_type"] == "refresh_token" }
    check.expect(!refreshes.isEmpty, "refresh token returned at sign-in was not available to refreshToken()")
    for refresh in refreshes {
        check.expect(formFields(refresh.body)["client_secret"] == nil, "refresh request included a client_secret parameter")
    }
    check.expect(!defaultsHold(placeholderRefreshedAccessToken), "UserDefaults contains the refreshed access token")
    let files = preferencesFiles(containing: placeholderRefreshedAccessToken)
    check.expect(files.isEmpty, "plaintext preferences file contains the refreshed access token: \(files.joined(separator: ", "))")
    expectTokensInKeychain(&check, markers: [placeholderRefreshedAccessToken])
    report("testRefreshedAccessTokenIsNotWrittenToUserDefaults", check)
}

func testLaunchDoesNotAdoptUserDefaultsSession() {
    var check = Check()
    UserDefaults.standard.set(placeholderAccessToken, forKey: "googleAccessToken")
    UserDefaults.standard.set(placeholderEmail, forKey: "googleUserEmail")
    flushPreferences()
    let service = GoogleAuthService.shared
    check.expect(!service.isAuthenticated, "launch treated UserDefaults tokens as an authenticated session")
    check.expect(service.accessToken == nil, "launch copied the UserDefaults access token into the session")
    report("testLaunchDoesNotAdoptUserDefaultsSession", check)
}

func testSignOutRemovesStoredTokens() {
    var check = Check()
    signInAndWaitForTokenExchange()
    GoogleAuthService.shared.signOut()
    flushPreferences()
    for marker in [placeholderAccessToken, placeholderRefreshToken] {
        check.expect(!defaultsHold(marker), "UserDefaults still contains \(marker) after signOut()")
        check.expect(KeychainTokenStore.itemsHolding(utf8: marker).isEmpty, "keychain still contains \(marker) after signOut()")
    }
    check.expect(!GoogleAuthService.shared.isAuthenticated, "signOut() left isAuthenticated set")
    report("testSignOutRemovesStoredTokens", check)
}

func report(_ name: String, _ check: Check) {
    if check.failures.isEmpty {
        print("PASS \(name)")
        return
    }
    print("FAIL \(name)")
    for failure in check.failures {
        print("  - \(failure)")
    }
    exitCode = 1
}

var exitCode: Int32 = 0

@main
struct TestRunner {
    static func main() {
        let selected = CommandLine.arguments.dropFirst().first ?? "all"
        URLProtocol.registerClass(LocalOAuthProtocol.self)
        switch selected {
        case "sign-in":
            testSignInDoesNotLeaveTokensInUserDefaults()
        case "refresh-read":
            testRefreshGrantDoesNotReadUserDefaults()
        case "refresh-write":
            testRefreshedAccessTokenIsNotWrittenToUserDefaults()
        case "restore":
            testLaunchDoesNotAdoptUserDefaultsSession()
        case "sign-out":
            testSignOutRemovesStoredTokens()
        case "all":
            fputs("Run one test name per process: sign-in, refresh-read, refresh-write, restore, sign-out\n", stderr)
            exitCode = 2
        default:
            fputs("Unknown test \(selected)\n", stderr)
            exitCode = 2
        }
        exit(exitCode)
    }
}
