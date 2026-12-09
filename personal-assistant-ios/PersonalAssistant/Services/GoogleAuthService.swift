import Foundation
import AuthenticationServices
import CoreFoundation
import Security
#if canImport(CryptoKit)
import CryptoKit
#endif

class GoogleAuthService: NSObject, ObservableObject {
    static let shared = GoogleAuthService()

    @Published var isAuthenticated = false
    @Published var userEmail: String?
    @Published var accessToken: String?

    private let clientId = "YOUR-GOOGLE-CLIENT-ID.apps.googleusercontent.com"
    private let redirectUri = "com.googleusercontent.apps.YOUR-CLIENT-ID:/oauth2redirect"

    // Retain session to prevent deallocation during OAuth flow
    private var authSession: ASWebAuthenticationSession?

    private override init() {
        super.init()
        removeLegacyStoredTokens()
        checkStoredAuth()
    }

    // MARK: - Authentication

    func signIn(presentingViewController: UIViewController? = nil) {
        // OAuth 2.0 scopes for Google services
        let scopes = [
            "https://www.googleapis.com/auth/userinfo.email",
            "https://www.googleapis.com/auth/userinfo.profile",
            "https://www.googleapis.com/auth/contacts.readonly",
            "https://www.googleapis.com/auth/calendar.readonly",
            "https://www.googleapis.com/auth/gmail.readonly"
        ].joined(separator: "%20")

        let codeVerifier = PKCE.makeCodeVerifier()
        let codeChallenge = PKCE.codeChallenge(for: codeVerifier)

        let authURL = "https://accounts.google.com/o/oauth2/v2/auth?" +
            "client_id=\(clientId)&" +
            "redirect_uri=\(redirectUri)&" +
            "response_type=code&" +
            "scope=\(scopes)&" +
            "code_challenge=\(codeChallenge)&" +
            "code_challenge_method=S256"

        guard let url = URL(string: authURL) else { return }

        // Extract just the scheme part for callback matching (e.g., "com.googleusercontent.apps.XXX")
        let callbackScheme = redirectUri.components(separatedBy: ":").first ?? redirectUri

        // Use ASWebAuthenticationSession for OAuth
        authSession = ASWebAuthenticationSession(url: url, callbackURLScheme: callbackScheme) { [weak self] callbackURL, error in
            guard error == nil, let callbackURL = callbackURL else {
                print("Authentication error: \(error?.localizedDescription ?? "Unknown error")")
                self?.authSession = nil
                return
            }

            // Extract authorization code
            if let code = self?.extractAuthCode(from: callbackURL) {
                self?.exchangeCodeForToken(code, codeVerifier: codeVerifier)
            }
            self?.authSession = nil // Release after completion
        }

        authSession?.presentationContextProvider = self
        authSession?.start()
    }

    func signOut() {
        accessToken = nil
        userEmail = nil
        isAuthenticated = false

        // Clear stored credentials
        TokenKeychain.delete(.accessToken)
        TokenKeychain.delete(.refreshToken)
        removeLegacyStoredTokens()
        UserDefaults.standard.removeObject(forKey: "googleUserEmail")
    }

    /// Earlier builds kept tokens in UserDefaults, which is an unencrypted plist
    /// included in device backups. Those copies are discarded, not migrated.
    private func removeLegacyStoredTokens() {
        UserDefaults.standard.removeObject(forKey: "googleAccessToken")
        UserDefaults.standard.removeObject(forKey: "googleRefreshToken")
    }

    // MARK: - Token Management

    private func extractAuthCode(from url: URL) -> String? {
        guard let components = URLComponents(url: url, resolvingAgainstBaseURL: false),
              let queryItems = components.queryItems,
              let code = queryItems.first(where: { $0.name == "code" })?.value else {
            return nil
        }
        return code
    }

    private func exchangeCodeForToken(_ code: String, codeVerifier: String) {
        let tokenURL = URL(string: "https://oauth2.googleapis.com/token")!
        var request = URLRequest(url: tokenURL)
        request.httpMethod = "POST"
        request.setValue("application/x-www-form-urlencoded", forHTTPHeaderField: "Content-Type")

        // iOS OAuth clients are public clients: PKCE replaces the client secret.
        let bodyParams = [
            "code": code,
            "client_id": clientId,
            "code_verifier": codeVerifier,
            "redirect_uri": redirectUri,
            "grant_type": "authorization_code"
        ]

        request.httpBody = bodyParams
            .map { "\($0.key)=\($0.value)" }
            .joined(separator: "&")
            .data(using: .utf8)

        URLSession.shared.dataTask(with: request) { [weak self] data, response, error in
            guard let data = data, error == nil else {
                print("Token exchange error: \(error?.localizedDescription ?? "Unknown error")")
                return
            }

            do {
                if let json = try JSONSerialization.jsonObject(with: data) as? [String: Any],
                   let accessToken = json["access_token"] as? String {
                    DispatchQueue.main.async {
                        self?.accessToken = accessToken
                        self?.isAuthenticated = true

                        // Store tokens
                        TokenKeychain.save(accessToken, for: .accessToken)
                        if let refreshToken = json["refresh_token"] as? String {
                            TokenKeychain.save(refreshToken, for: .refreshToken)
                        }

                        // Fetch user info
                        self?.fetchUserInfo()
                    }
                }
            } catch {
                print("JSON parsing error: \(error.localizedDescription)")
            }
        }.resume()
    }

    private func fetchUserInfo() {
        guard let accessToken = accessToken else { return }

        let userInfoURL = URL(string: "https://www.googleapis.com/oauth2/v2/userinfo")!
        var request = URLRequest(url: userInfoURL)
        request.setValue("Bearer \(accessToken)", forHTTPHeaderField: "Authorization")

        URLSession.shared.dataTask(with: request) { [weak self] data, response, error in
            guard let data = data, error == nil else { return }

            do {
                if let json = try JSONSerialization.jsonObject(with: data) as? [String: Any],
                   let email = json["email"] as? String {
                    DispatchQueue.main.async {
                        self?.userEmail = email
                        UserDefaults.standard.set(email, forKey: "googleUserEmail")
                    }
                }
            } catch {
                print("Error parsing user info: \(error.localizedDescription)")
            }
        }.resume()
    }

    private func checkStoredAuth() {
        if let storedToken = TokenKeychain.read(.accessToken),
           let storedEmail = UserDefaults.standard.string(forKey: "googleUserEmail") {
            accessToken = storedToken
            userEmail = storedEmail
            isAuthenticated = true
        }
    }

    func refreshToken() {
        guard let refreshToken = TokenKeychain.read(.refreshToken) else {
            return
        }

        let tokenURL = URL(string: "https://oauth2.googleapis.com/token")!
        var request = URLRequest(url: tokenURL)
        request.httpMethod = "POST"
        request.setValue("application/x-www-form-urlencoded", forHTTPHeaderField: "Content-Type")

        let bodyParams = [
            "client_id": clientId,
            "refresh_token": refreshToken,
            "grant_type": "refresh_token"
        ]

        request.httpBody = bodyParams
            .map { "\($0.key)=\($0.value)" }
            .joined(separator: "&")
            .data(using: .utf8)

        URLSession.shared.dataTask(with: request) { [weak self] data, response, error in
            guard let data = data, error == nil else { return }

            do {
                if let json = try JSONSerialization.jsonObject(with: data) as? [String: Any],
                   let accessToken = json["access_token"] as? String {
                    DispatchQueue.main.async {
                        self?.accessToken = accessToken
                        TokenKeychain.save(accessToken, for: .accessToken)
                        if let rotatedRefreshToken = json["refresh_token"] as? String {
                            TokenKeychain.save(rotatedRefreshToken, for: .refreshToken)
                        }
                    }
                }
            } catch {
                print("Error refreshing token: \(error.localizedDescription)")
            }
        }.resume()
    }
}

// MARK: - Token storage

/// OAuth tokens live only in the Keychain, readable after first unlock and never
/// included in backups or moved to another device. Queries are built with
/// CoreFoundation calls so this file also compiles against non-Darwin Foundation.
private enum TokenKeychain {
    enum Item: String {
        case accessToken = "googleAccessToken"
        case refreshToken = "googleRefreshToken"
    }

    private static let service = "PersonalAssistant.GoogleOAuth"

    static func save(_ token: String, for item: Item) {
        delete(item)
        let data = Data(token.utf8)
        let value = data.withUnsafeBytes { buffer in
            CFDataCreate(nil, buffer.bindMemory(to: UInt8.self).baseAddress, data.count)
        }
        guard let value else { return }
        let status = SecItemAdd(query(for: item, extra: [
            (kSecAttrAccessible, kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly),
            (kSecValueData, value)
        ]), nil)
        if status != errSecSuccess {
            print("Keychain write failed for \(item.rawValue): \(status)")
        }
    }

    static func read(_ item: Item) -> String? {
        var result: CFTypeRef?
        let status = SecItemCopyMatching(query(for: item, extra: [
            (kSecReturnData, kCFBooleanTrue),
            (kSecMatchLimit, kSecMatchLimitOne)
        ]), &result)
        guard status == errSecSuccess, let data = result as? Data else { return nil }
        return String(data: data, encoding: .utf8)
    }

    static func delete(_ item: Item) {
        _ = SecItemDelete(query(for: item))
    }

    private static func query(for item: Item, extra: [(CFString, AnyObject)] = []) -> CFDictionary {
        let entries: [(CFString, AnyObject)] = [
            (kSecClass, kSecClassGenericPassword),
            (kSecAttrService, cfString(service)),
            (kSecAttrAccount, cfString(item.rawValue))
        ] + extra
        var keyCallBacks = kCFTypeDictionaryKeyCallBacks
        var valueCallBacks = kCFTypeDictionaryValueCallBacks
        let query = CFDictionaryCreateMutable(nil, entries.count, &keyCallBacks, &valueCallBacks)!
        for (key, value) in entries {
            CFDictionarySetValue(query, Unmanaged.passUnretained(key).toOpaque(), Unmanaged.passUnretained(value).toOpaque())
        }
        return query
    }

    private static func cfString(_ string: String) -> CFString {
        CFStringCreateWithCString(nil, string, CFStringBuiltInEncodings.UTF8.rawValue)
    }
}

// MARK: - PKCE (RFC 7636)

private enum PKCE {
    static func makeCodeVerifier() -> String {
        var generator = SystemRandomNumberGenerator()
        let bytes = (0..<32).map { _ in UInt8.random(in: .min ... .max, using: &generator) }
        return base64URL(Data(bytes))
    }

    static func codeChallenge(for verifier: String) -> String {
        base64URL(sha256(Data(verifier.utf8)))
    }

    private static func base64URL(_ data: Data) -> String {
        data.base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
    }

    #if canImport(CryptoKit)
    private static func sha256(_ data: Data) -> Data {
        Data(SHA256.hash(data: data))
    }
    #else
    private static let roundConstants: [UInt32] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
    ]

    private static func sha256(_ data: Data) -> Data {
        var message = [UInt8](data)
        let bitLength = UInt64(message.count) * 8
        message.append(0x80)
        while message.count % 64 != 56 {
            message.append(0)
        }
        for shift in stride(from: 56, through: 0, by: -8) {
            message.append(UInt8(truncatingIfNeeded: bitLength >> UInt64(shift)))
        }

        var hash: [UInt32] = [
            0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19
        ]
        func rotr(_ x: UInt32, _ n: UInt32) -> UInt32 { (x >> n) | (x << (32 - n)) }

        for chunk in stride(from: 0, to: message.count, by: 64) {
            var w = [UInt32](repeating: 0, count: 64)
            for i in 0..<16 {
                let j = chunk + i * 4
                w[i] = UInt32(message[j]) << 24 | UInt32(message[j + 1]) << 16 | UInt32(message[j + 2]) << 8 | UInt32(message[j + 3])
            }
            for i in 16..<64 {
                let s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3)
                let s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10)
                w[i] = w[i - 16] &+ s0 &+ w[i - 7] &+ s1
            }
            var (a, b, c, d, e, f, g, h) = (hash[0], hash[1], hash[2], hash[3], hash[4], hash[5], hash[6], hash[7])
            for i in 0..<64 {
                let s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)
                let ch = (e & f) ^ (~e & g)
                let t1 = h &+ s1 &+ ch &+ roundConstants[i] &+ w[i]
                let s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)
                let maj = (a & b) ^ (a & c) ^ (b & c)
                let t2 = s0 &+ maj
                (h, g, f, e, d, c, b, a) = (g, f, e, d &+ t1, c, b, a, t1 &+ t2)
            }
            for (index, value) in [a, b, c, d, e, f, g, h].enumerated() {
                hash[index] = hash[index] &+ value
            }
        }

        var digest = Data()
        for value in hash {
            for shift in stride(from: 24, through: 0, by: -8) {
                digest.append(UInt8(truncatingIfNeeded: value >> UInt32(shift)))
            }
        }
        return digest
    }
    #endif
}

// MARK: - ASWebAuthenticationPresentationContextProviding

extension GoogleAuthService: ASWebAuthenticationPresentationContextProviding {
    func presentationAnchor(for session: ASWebAuthenticationSession) -> ASPresentationAnchor {
        return UIApplication.shared.windows.first { $0.isKeyWindow } ?? ASPresentationAnchor()
    }
}
