@_exported import Foundation
@_exported import FoundationNetworking

/// Stand-in for Combine, which this Linux toolchain does not ship. The app
/// source uses these names through `import AuthenticationServices` only when
/// this test module is on the import path. Property values are stored plainly
/// so the test can read them.
@propertyWrapper
public struct Published<Value> {
    public var wrappedValue: Value
    public init(wrappedValue: Value) {
        self.wrappedValue = wrappedValue
    }
}

public protocol ObservableObject: AnyObject {}

public class UIViewController: NSObject {}

public class ASPresentationAnchor: NSObject {}

public protocol ASWebAuthenticationPresentationContextProviding: NSObjectProtocol {
    func presentationAnchor(for session: ASWebAuthenticationSession) -> ASPresentationAnchor
}

public class UIWindow: ASPresentationAnchor {
    public var isKeyWindow: Bool = false
}

public class UIApplication: NSObject {
    public static let shared = UIApplication()
    public var windows: [UIWindow] = []
}

/// Delivers the callback URL the way ASWebAuthenticationSession does after the
/// browser redirects: `start()` returns, then the completion handler is invoked
/// on the main queue with the callback URL or an error.
public class ASWebAuthenticationSession: NSObject {
    public static var lastAuthorizationURL: URL?
    public static var callbackURL: URL?

    public weak var presentationContextProvider: ASWebAuthenticationPresentationContextProviding?

    private let completionHandler: (URL?, Error?) -> Void

    public init(url: URL, callbackURLScheme: String?, completionHandler: @escaping (URL?, Error?) -> Void) {
        self.completionHandler = completionHandler
        super.init()
        Self.lastAuthorizationURL = url
        _ = callbackURLScheme
    }

    public func start() -> Bool {
        let handler = completionHandler
        DispatchQueue.main.async {
            if let callbackURL = Self.callbackURL {
                handler(callbackURL, nil)
            } else {
                handler(nil, NSError(domain: "ASWebAuthenticationSession", code: 1, userInfo: [
                    NSLocalizedDescriptionKey: "No callback URL configured"
                ]))
            }
        }
        return true
    }
}
