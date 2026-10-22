//! 线程→核绑定与内存锁页（counter-design.md §5 运维基线）。
//!
//! * Linux：`sched_setaffinity` 精确绑定 CPU 集；`sched_getcpu` 查询当前核
//! * macOS：`thread_policy_set(THREAD_AFFINITY_POLICY)` 标签式亲和（尽力而为，
//!   由调度器合并同标签线程，语义弱于 Linux——仅建议开发环境使用）
//! * `mlockall`：当前与未来映射全部锁入物理内存，杜绝热路径缺页

#![allow(unsafe_code)]

use std::io;

/// 将当前线程绑定到指定逻辑核（0 起）。
#[cfg(target_os = "linux")]
/// 将当前线程绑定到指定逻辑核（0 起）。
pub fn pin_current_thread(core: usize) -> io::Result<()> {
    // 安全性：cpu_set_t 由本函数栈内构造并仅本线程使用
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(core, &mut set);
        let r = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if r == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

#[cfg(target_os = "macos")]
/// 将当前线程绑定到指定逻辑核（0 起）。
pub fn pin_current_thread(core: usize) -> io::Result<()> {
    // 安全性：policy 数据为本线程栈上局部，调用期间存活
    unsafe {
        let thread = libc::pthread_mach_thread_np(libc::pthread_self());
        let mut policy = libc::thread_affinity_policy_data_t {
            affinity_tag: core as i32 + 1,
        };
        let r = libc::thread_policy_set(
            thread,
            libc::THREAD_AFFINITY_POLICY as u32,
            &mut policy as *mut _ as *mut i32,
            1,
        );
        if r == libc::KERN_SUCCESS {
            Ok(())
        } else {
            Err(io::Error::from_raw_os_error(r))
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn pin_current_thread(_core: usize) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "平台不支持线程亲和",
    ))
}

/// 当前线程所在逻辑核（Linux 可查；macOS 无廉价 API，返回 None）。
#[cfg(target_os = "linux")]
/// 当前线程所在逻辑核（平台无廉价 API 时返回 None）。
pub fn current_core() -> Option<u32> {
    // 安全性：sched_getcpu 无副作用
    let c = unsafe { libc::sched_getcpu() };
    (c >= 0).then_some(c as u32)
}

#[cfg(not(target_os = "linux"))]
#[must_use]
/// 当前线程所在逻辑核（平台无廉价 API 时返回 None）。
pub fn current_core() -> Option<u32> {
    None
}

/// 系统可用并行度（逻辑核数）。
pub fn core_count() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// 锁定当前与未来内存映射（mlockall），防热路径缺页。需要权限或 RLIMIT_MEMLOCK 足够。
#[cfg(unix)]
pub fn lock_memory() -> io::Result<()> {
    // 安全性：mlockall 仅影响本进程页驻留策略
    let r = unsafe { libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE) };
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(unix))]
pub fn lock_memory() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "平台不支持 mlockall",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_count_sane() {
        assert!(core_count() >= 1);
    }

    #[test]
    #[cfg_attr(not(unix), ignore)]
    fn pin_roundtrip() {
        // 绑定到当前核（自洽目标：必然存在）
        if let Some(c) = current_core() {
            pin_current_thread(c as usize).expect("绑定自身所在核应成功");
            assert_eq!(current_core(), Some(c));
        } else {
            // macOS：Intel 可设标签；Apple Silicon 已废弃（KERN_NOT_SUPPORTED）——两者皆算通过
            match pin_current_thread(0) {
                Ok(()) => {}
                // macOS / Darwin: KERN_NOT_SUPPORTED = 89
                // Apple Silicon 已废弃 thread affinity，返回该错误
                Err(e) if e.raw_os_error() == Some(89) => {}
                Err(e) if e.raw_os_error() == Some(46) => {}
                Err(e) => panic!("意外的亲和失败: {e}"),
            }
        }
    }

    #[test]
    fn pin_invalid_core_errors() {
        // Linux 上超界核号应返回错误；macOS 标签无界则跳过断言
        #[cfg(target_os = "linux")]
        {
            let bad = 1 << 20;
            assert!(pin_current_thread(bad).is_err());
        }
    }
}
