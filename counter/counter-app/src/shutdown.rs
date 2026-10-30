#![allow(dead_code)]
//! 优雅停机信号：SIGINT/SIGTERM → 全局原子标志。
//!
//! 处理器仅做原子存储（async-signal-safe）；各线程循环内以 Relaxed 轮询。
#![allow(unsafe_code)]

use std::sync::atomic::{AtomicBool, Ordering};

static SHUTDOWN: AtomicBool = AtomicBool::new(false);
static RELOAD: AtomicBool = AtomicBool::new(false);

extern "C" fn on_signal(_sig: i32) {
    SHUTDOWN.store(true, Ordering::Relaxed);
}

extern "C" fn on_reload(_sig: i32) {
    RELOAD.store(true, Ordering::Relaxed);
}

/// 注册 SIGINT/SIGTERM（停机）与 SIGUSR1（风控规则热更）处理器（幂等；重复注册返回 Ok）。
pub fn install() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        // 安全性：signal 注册无副作用；处理器仅原子存储（async-signal-safe）
        unsafe {
            if libc::signal(libc::SIGINT, on_signal as libc::sighandler_t) == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
            if libc::signal(libc::SIGTERM, on_signal as libc::sighandler_t) == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
            if libc::signal(libc::SIGUSR1, on_reload as libc::sighandler_t) == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "平台不支持 signal",
        ))
    }
}

/// 是否已请求停机。
#[inline]
pub fn requested() -> bool {
    SHUTDOWN.load(Ordering::Relaxed)
}

/// 是否已请求风控规则热更（SIGUSR1；取走并复位）。
#[inline]
pub fn take_reload_request() -> bool {
    RELOAD.swap(false, Ordering::AcqRel)
}

/// 直接置位（测试与编程式停机）。
pub fn request() {
    SHUTDOWN.store(true, Ordering::Release);
}

/// 复位（仅测试用）。
pub fn reset_for_test() {
    SHUTDOWN.store(false, Ordering::Release);
}
