import CoreFoundation
import Foundation

/// In-memory stand-in for the SecItem calls in Apple's Security framework.
/// Attribute names and accessibility values match
/// OSX/sec/Security/SecItemConstants.c in apple-oss-distributions/Security.
/// Items stay in this process. Nothing is written to disk.

public typealias OSStatus = Int32

public let errSecSuccess: OSStatus = 0
public let errSecParam: OSStatus = -50
public let errSecItemNotFound: OSStatus = -25300
public let errSecDuplicateItem: OSStatus = -25299

private func cf(_ value: StaticString) -> CFString {
    CFStringCreateWithCString(kCFAllocatorDefault, value.utf8Start, CFStringBuiltInEncodings.UTF8.rawValue)
}

public func text(_ value: CFString) -> String {
    let length = CFStringGetLength(value)
    let size = CFStringGetMaximumSizeForEncoding(length, CFStringBuiltInEncodings.UTF8.rawValue) + 1
    var buffer = [CChar](repeating: 0, count: size)
    guard CFStringGetCString(value, &buffer, size, CFStringBuiltInEncodings.UTF8.rawValue) else {
        return ""
    }
    return String(cString: buffer)
}

public let kSecClass: CFString = cf("class")
public let kSecClassGenericPassword: CFString = cf("genp")
public let kSecClassInternetPassword: CFString = cf("inet")

public let kSecAttrAccessible: CFString = cf("pdmn")
public let kSecAttrAccount: CFString = cf("acct")
public let kSecAttrService: CFString = cf("svce")
public let kSecAttrAccessibleWhenUnlocked: CFString = cf("ak")
public let kSecAttrAccessibleAfterFirstUnlock: CFString = cf("ck")
public let kSecAttrAccessibleAlways: CFString = cf("dk")
public let kSecAttrAccessibleWhenPasscodeSetThisDeviceOnly: CFString = cf("akpu")
public let kSecAttrAccessibleWhenUnlockedThisDeviceOnly: CFString = cf("aku")
public let kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly: CFString = cf("cku")
public let kSecAttrAccessibleAlwaysThisDeviceOnly: CFString = cf("dku")

public let kSecMatchLimit: CFString = cf("m_Limit")
public let kSecMatchLimitOne: CFString = cf("m_LimitOne")
public let kSecMatchLimitAll: CFString = cf("m_LimitAll")

public let kSecReturnData: CFString = cf("r_Data")
public let kSecReturnAttributes: CFString = cf("r_Attributes")
public let kSecValueData: CFString = cf("v_Data")

private let controlKeys: Set<String> = [
    text(kSecReturnData),
    text(kSecReturnAttributes),
    text(kSecMatchLimit)
]

private let storeLock = NSLock()
private var items: [[String: Any]] = []

private func normalize(_ value: CFTypeRef?) -> Any? {
    guard let value else { return nil }
    let typeID = CFGetTypeID(value)
    if typeID == CFStringGetTypeID() {
        return text(unsafeBitCast(value, to: CFString.self))
    }
    if typeID == CFDataGetTypeID() {
        let data = unsafeBitCast(value, to: CFData.self)
        let pointer = CFDataGetBytePtr(data)
        let length = CFDataGetLength(data)
        if let pointer, length > 0 {
            return Data(bytes: pointer, count: length)
        }
        return Data()
    }
    if typeID == CFBooleanGetTypeID() {
        return CFBooleanGetValue(unsafeBitCast(value, to: CFBoolean.self))
    }
    return value
}

private func dictionary(_ query: CFDictionary) -> [String: Any] {
    let count = CFDictionaryGetCount(query)
    var keys = [Unmanaged<CFString>?](repeating: nil, count: count)
    var values = [Unmanaged<CFTypeRef>?](repeating: nil, count: count)
    keys.withUnsafeMutableBufferPointer { keyBuffer in
        values.withUnsafeMutableBufferPointer { valueBuffer in
            CFDictionaryGetKeysAndValues(
                query,
                UnsafeMutableRawPointer(keyBuffer.baseAddress!).assumingMemoryBound(to: UnsafeRawPointer?.self),
                UnsafeMutableRawPointer(valueBuffer.baseAddress!).assumingMemoryBound(to: UnsafeRawPointer?.self)
            )
        }
    }
    var copy: [String: Any] = [:]
    for index in 0..<count {
        guard let key = keys[index]?.takeUnretainedValue() else { continue }
        copy[text(key)] = normalize(values[index]?.takeUnretainedValue())
    }
    return copy
}

private func stringValue(_ value: Any?) -> String? {
    switch value {
    case let text as String:
        return text
    case let text as NSString:
        return text as String
    default:
        return nil
    }
}

private func dataValue(_ value: Any?) -> Data? {
    switch value {
    case let data as Data:
        return data
    case let data as NSData:
        return data as Data
    default:
        return nil
    }
}

private func isTrue(_ value: Any?) -> Bool {
    switch value {
    case let flag as Bool:
        return flag
    case let number as NSNumber:
        return number.boolValue
    default:
        return false
    }
}

private func sameAttribute(_ stored: Any?, _ query: Any?) -> Bool {
    if let left = stringValue(stored), let right = stringValue(query) {
        return left == right
    }
    if let left = dataValue(stored), let right = dataValue(query) {
        return left == right
    }
    return false
}

private func matches(_ item: [String: Any], query: [String: Any]) -> Bool {
    for (key, expected) in query where !controlKeys.contains(key) {
        if !sameAttribute(item[key], expected) {
            return false
        }
    }
    return true
}

private func identityMatches(_ item: [String: Any], query: [String: Any]) -> Bool {
    let keys = [text(kSecClass), text(kSecAttrAccount), text(kSecAttrService)]
    for key in keys {
        if query[key] != nil && !sameAttribute(item[key], query[key]) {
            return false
        }
    }
    return query[text(kSecClass)] != nil
}

private func resultValue(for item: [String: Any], query: [String: Any]) -> Any? {
    let wantsData = isTrue(query[text(kSecReturnData)])
    let wantsAttributes = isTrue(query[text(kSecReturnAttributes)])
    if wantsData && wantsAttributes {
        return item as NSDictionary
    }
    if wantsData {
        return dataValue(item[text(kSecValueData)]).map { $0 as NSData }
    }
    if wantsAttributes {
        var attributes = item
        attributes.removeValue(forKey: text(kSecValueData))
        return attributes as NSDictionary
    }
    return nil
}

public func SecItemCopyMatching(_ query: CFDictionary, _ result: UnsafeMutablePointer<CFTypeRef?>?) -> OSStatus {
    let parsed = dictionary(query)
    guard parsed[text(kSecClass)] != nil else { return errSecParam }
    let limit = stringValue(parsed[text(kSecMatchLimit)])
    storeLock.lock()
    let found = items.filter { matches($0, query: parsed) }
    storeLock.unlock()
    guard !found.isEmpty else { return errSecItemNotFound }
    if limit == text(kSecMatchLimitAll) {
        let values = found.compactMap { resultValue(for: $0, query: parsed) as? NSObject }
        result?.pointee = unsafeBitCast(values as NSArray, to: CFTypeRef.self)
        return errSecSuccess
    }
    guard let value = resultValue(for: found[0], query: parsed) else {
        return errSecParam
    }
    result?.pointee = value as CFTypeRef
    return errSecSuccess
}

public func SecItemAdd(_ attributes: CFDictionary, _ result: UnsafeMutablePointer<CFTypeRef?>?) -> OSStatus {
    let parsed = dictionary(attributes)
    guard parsed[text(kSecClass)] != nil else { return errSecParam }
    guard dataValue(parsed[text(kSecValueData)]) != nil else { return errSecParam }
    storeLock.lock()
    if items.contains(where: { identityMatches($0, query: parsed) }) {
        storeLock.unlock()
        return errSecDuplicateItem
    }
    items.append(parsed)
    storeLock.unlock()
    if result != nil {
        return SecItemCopyMatching(attributes, result)
    }
    return errSecSuccess
}

public func SecItemUpdate(_ query: CFDictionary, _ attributesToUpdate: CFDictionary) -> OSStatus {
    let parsed = dictionary(query)
    let updates = dictionary(attributesToUpdate)
    guard parsed[text(kSecClass)] != nil else { return errSecParam }
    storeLock.lock()
    var changed = false
    for index in items.indices where matches(items[index], query: parsed) {
        for (key, value) in updates where !controlKeys.contains(key) {
            items[index][key] = value
        }
        changed = true
    }
    storeLock.unlock()
    return changed ? errSecSuccess : errSecItemNotFound
}

public func SecItemDelete(_ query: CFDictionary) -> OSStatus {
    let parsed = dictionary(query)
    guard parsed[text(kSecClass)] != nil else { return errSecParam }
    storeLock.lock()
    let before = items.count
    items.removeAll { matches($0, query: parsed) }
    let removed = items.count != before
    storeLock.unlock()
    return removed ? errSecSuccess : errSecItemNotFound
}

public enum KeychainTokenStore {
    public static func itemsHolding(utf8 marker: String) -> [[String: Any]] {
        let needle = Data(marker.utf8)
        storeLock.lock()
        let found = items.filter { dataValue($0[text(kSecValueData)]) == needle }
        storeLock.unlock()
        return found
    }
}
