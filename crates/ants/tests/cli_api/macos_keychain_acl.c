#include <CoreFoundation/CoreFoundation.h>
#include <Security/Security.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static bool interaction_disabled = false;

static CFStringRef fixture_string(CFAllocatorRef allocator, const UInt8 *bytes, CFIndex length,
                                  CFStringEncoding encoding, Boolean loss) {
    /* Ants creates this service string while building its Keychain query, after Foundation starts. */
    if (!interaction_disabled && getenv("ANTS_TEST_NO_INTERACTION") && bytes && length == 4 &&
        encoding == kCFStringEncodingUTF8 && !memcmp(bytes, "ants", 4)) {
        OSStatus status = SecKeychainSetUserInteractionAllowed(false);
        if (status) { fprintf(stderr, "fixture interaction: %d\n", (int)status); _exit(96); }
        interaction_disabled = true;
    }
    if (length == 0) return CFStringCreateWithBytesNoCopy(allocator, bytes, length, encoding, loss, kCFAllocatorNull);
    if (!bytes || length < 0) return NULL;
    CFAllocatorRef contents = allocator ? allocator : CFAllocatorGetDefault();
    void *copy = CFAllocatorAllocate(contents, length, 0);
    if (!copy) return NULL;
    memcpy(copy, bytes, length);
    return CFStringCreateWithBytesNoCopy(allocator, copy, length, encoding, loss, contents);
}

static OSStatus fixture_item_add(CFDictionaryRef attributes, CFTypeRef *result) {
    const char *writer = getenv("ANTS_TEST_ACL_WRITER");
    CFStringRef account = CFDictionaryGetValue(attributes, kSecAttrAccount);
    CFStringRef service = CFDictionaryGetValue(attributes, kSecAttrService);
    if (!writer || !account || !service || !CFEqual(service, CFSTR("ants"))) return errSecParam;
    SecAccessRef access = NULL;
    OSStatus status = 0;
    if (CFStringHasPrefix(account, CFSTR("U"))) {
        SecTrustedApplicationRef application = NULL;
        status = SecTrustedApplicationCreateFromPath(writer, &application);
        if (status) return status;
        CFArrayRef trusted = CFArrayCreate(NULL, (const void **)&application, 1, &kCFTypeArrayCallBacks);
        status = SecAccessCreate(CFSTR("ants"), trusted, &access);
        if (status) return status;
        CFArrayRef owners = SecAccessCopyMatchingACLList(access, kSecACLAuthorizationChangeACL);
        if (!owners || CFArrayGetCount(owners) != 1) return errSecParam;
        SecACLRef owner = (SecACLRef)CFArrayGetValueAtIndex(owners, 0);
        /* Only fixture owner authorization is open; data remains restricted to the Ants writer. */
        status = SecACLSetContents(owner, NULL, CFSTR(""), 0);
        if (status) return status;
        CFRelease(owners);
        CFRelease(trusted);
        CFRelease(application);
    } else if (!CFStringHasPrefix(account, CFSTR("X"))) {
        return errSecParam;
    }
    char account_bytes[128] = {0};
    if (!CFStringGetCString(account, account_bytes, sizeof(account_bytes), kCFStringEncodingUTF8)) return errSecParam;
    CFDataRef data = CFDictionaryGetValue(attributes, kSecValueData);
    if (!data) return errSecParam;
    SecKeychainAttribute attrs[] = {
        {kSecServiceItemAttr, 4, "ants"},
        {kSecAccountItemAttr, (UInt32)strlen(account_bytes), account_bytes},
    };
    SecKeychainAttributeList list = {2, attrs};
    SecKeychainRef keychain = NULL;
    status = SecKeychainCopyDefault(&keychain);
    if (status) return status;
    status = SecKeychainItemCreateFromContent(kSecGenericPasswordItemClass, &list, (UInt32)CFDataGetLength(data),
                                             CFDataGetBytePtr(data), keychain, access, NULL);
    CFRelease(keychain);
    if (access) CFRelease(access);
    return status;
}

__attribute__((used, section("__DATA,__interpose")))
static struct { const void *replacement; const void *replacee; } item_interpose[] = {
    {fixture_item_add, SecItemAdd},
    {fixture_string, CFStringCreateWithBytes},
};

static void grant(void) {
    const char *key = getenv("ANTS_TEST_ACL_KEY");
    if (!key) return;
    const char *path = getenv("ANTS_TEST_ACL_KEYCHAIN");
    const char *apps = getenv("ANTS_TEST_ACL_APPS");
    if (!path || !apps) _exit(90);

    SecKeychainRef keychain = NULL;
    OSStatus status = SecKeychainOpen(path, &keychain);
    if (status) { fprintf(stderr, "fixture open: %d\n", (int)status); _exit(91); }
    const char *password = getenv("ANTS_TEST_ACL_PASSWORD");
    if (!password) password = "fixture-only";
    status = SecKeychainUnlock(keychain, (UInt32)strlen(password), password, true);
    if (status) { fprintf(stderr, "fixture unlock: %d\n", (int)status); _exit(91); }
    CFStringRef service = CFStringCreateWithCString(NULL, "ants", kCFStringEncodingUTF8);
    CFStringRef account = CFStringCreateWithCString(NULL, key, kCFStringEncodingUTF8);
    CFArrayRef search = CFArrayCreate(NULL, (const void **)&keychain, 1, &kCFTypeArrayCallBacks);
    const void *keys[] = {kSecClass, kSecAttrService, kSecAttrAccount, kSecMatchSearchList, kSecReturnRef,
                          kSecMatchLimit};
    const void *values[] = {kSecClassGenericPassword, service, account, search, kCFBooleanTrue, kSecMatchLimitAll};
    CFDictionaryRef query = CFDictionaryCreate(NULL, keys, values, 6, &kCFTypeDictionaryKeyCallBacks,
                                                &kCFTypeDictionaryValueCallBacks);
    CFTypeRef result = NULL;
    status = SecItemCopyMatching(query, &result);
    if (status) { fprintf(stderr, "fixture lookup: %d\n", (int)status); _exit(92); }
    CFArrayRef items = (CFArrayRef)result;
    if (CFGetTypeID(result) != CFArrayGetTypeID() || CFArrayGetCount(items) != 1) _exit(92);
    CFTypeRef item = CFArrayGetValueAtIndex(items, 0);
    CFRetain(item);

    CFMutableArrayRef trusted = CFArrayCreateMutable(NULL, 0, &kCFTypeArrayCallBacks);
    char *app_list = strdup(apps);
    for (char *app = strtok(app_list, "\n"); app; app = strtok(NULL, "\n")) {
        SecTrustedApplicationRef application = NULL;
        status = SecTrustedApplicationCreateFromPath(app, &application);
        if (status) { fprintf(stderr, "fixture trusted %s: %d\n", app, (int)status); _exit(93); }
        CFArrayAppendValue(trusted, application);
        CFRelease(application);
    }
    free(app_list);
    SecAccessRef access = NULL;
    status = SecAccessCreate(CFSTR("ants"), trusted, &access);
    if (status) { fprintf(stderr, "fixture access: %d\n", (int)status); _exit(94); }
    CFArrayRef owners = SecAccessCopyMatchingACLList(access, kSecACLAuthorizationChangeACL);
    if (!owners || CFArrayGetCount(owners) != 1) _exit(94);
    SecACLRef owner = (SecACLRef)CFArrayGetValueAtIndex(owners, 0);
    status = SecACLSetContents(owner, NULL, CFSTR(""), 0);
    if (status) _exit(94);
    CFRelease(owners);
    UInt32 length = 0;
    void *data = NULL;
    status = SecKeychainItemCopyContent((SecKeychainItemRef)item, NULL, NULL, &length, &data);
    if (status) { fprintf(stderr, "fixture data: %d\n", (int)status); _exit(95); }
    status = SecKeychainItemDelete((SecKeychainItemRef)item);
    if (status) { fprintf(stderr, "fixture delete: %d\n", (int)status); _exit(95); }
    SecKeychainAttribute attrs[] = {
        {kSecServiceItemAttr, 4, "ants"},
        {kSecAccountItemAttr, (UInt32)strlen(key), (void *)key},
    };
    SecKeychainAttributeList list = {2, attrs};
    /* Recreate the same fixture key and data with the requested ACL: changing an existing owner's
       ACL requires interactive macOS authorization, which is not available to a CLI test. */
    status = SecKeychainItemCreateFromContent(kSecGenericPasswordItemClass, &list, length, data,
                                             keychain, access, NULL);
    if (status) { fprintf(stderr, "fixture recreate: %d\n", (int)status); _exit(95); }
    SecKeychainItemFreeContent(NULL, data);
    CFRelease(access);
    CFRelease(trusted);
    CFRelease(item);
    CFRelease(items);
    CFRelease(query);
    CFRelease(search);
    CFRelease(account);
    CFRelease(service);
    CFRelease(keychain);
    fprintf(stderr, "fixture ACL updated\n");
}

__attribute__((constructor))
static void register_grant(void) {
    atexit(grant);
}
