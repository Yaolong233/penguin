#import <Foundation/Foundation.h>
#import <Security/Security.h>

// All callers pass a validated, 36-byte ASCII account. One immutable item per saved profile.
int penguin_profile(int action, const char *account, unsigned char *bytes, size_t length) {
    @autoreleasepool {
        NSString *name = [[NSString alloc] initWithBytes:account length:36 encoding:NSASCIIStringEncoding];
        NSMutableDictionary *query = [@{
            (__bridge id)kSecClass: (__bridge id)kSecClassGenericPassword,
            (__bridge id)kSecAttrService: @"local.penguin.desktop.model",
            (__bridge id)kSecAttrAccount: name
        } mutableCopy];
        if (action == 1) {
            query[(__bridge id)kSecValueData] = [NSData dataWithBytes:bytes length:length];
            return SecItemAdd((__bridge CFDictionaryRef)query, NULL);
        }
        if (action == 2) {
            OSStatus result = SecItemDelete((__bridge CFDictionaryRef)query);
            return result == errSecItemNotFound ? 0 : result;
        }
        query[(__bridge id)kSecReturnData] = @YES;
        CFTypeRef value = NULL;
        OSStatus result = SecItemCopyMatching((__bridge CFDictionaryRef)query, &value);
        if (result != errSecSuccess) return result;
        NSData *data = CFBridgingRelease(value);
        if (!data.length || data.length > length) return errSecDecode;
        [data getBytes:bytes length:data.length];
        return (int)data.length;
    }
}
