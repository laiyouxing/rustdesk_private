// kSCNetworkInterfaceTypeIrDA 在 iOS SDK 的 SystemConfiguration 框架里没有导出符号，
// 而 system-configuration-sys 的 Rust 绑定引用了它，归档时会报 undefined symbol。
// 这里提供同名数据符号，值用 Apple 历史上的接口类型常量 "IrDA"，
// 只用于接口类型比较，不影响其它 SystemConfiguration 调用。
#import <CoreFoundation/CoreFoundation.h>

CFStringRef kSCNetworkInterfaceTypeIrDA = NULL;

__attribute__((constructor)) static void rustdesk_init_irda_compat(void) {
    if (kSCNetworkInterfaceTypeIrDA == NULL) {
        kSCNetworkInterfaceTypeIrDA = CFSTR("IrDA");
    }
}
