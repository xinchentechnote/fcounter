//! SeqLock：单写多读快照（热线程写 / 冷线程读，用于指标与订单簿可视化）。
//!
//! 协议：版本号奇数=写入中。写者两次递增版本夹住易失写入；
//! 读者读取前后版本一致且为偶数时，数据视图视为原子。
//!
//! * 写侧仅一个线程（契约），无竞争开销：两次版本写 + 数据易失拷贝
//! * 读侧重试循环（写进行中自旋让出）
//! * `T: Copy`：数据以易失整块读写传递

#![allow(unsafe_code)]

use core::cell::UnsafeCell;
use core::ptr;
use core::sync::atomic::{fence, AtomicU32, Ordering};

/// 单写多读快照锁（内部数据 UnsafeCell，协议见模块文档）。
pub struct SeqLock<T> {
    version: AtomicU32,
    data: UnsafeCell<T>,
}

// 安全性：T 跨线程 Copy 传递；写者唯一为契约前提（版本协议依赖单写者递增）
unsafe impl<T: Copy + Send> Sync for SeqLock<T> {}

impl<T: Copy + Default> Default for SeqLock<T> {
    fn default() -> Self {
        SeqLock::new(T::default())
    }
}

impl<T: Copy> SeqLock<T> {
    /// 以初值创建。
    pub fn new(v: T) -> Self {
        SeqLock {
            version: AtomicU32::new(0),
            data: UnsafeCell::new(v),
        }
    }

    /// 写者：整块覆盖（仅允许单一热线程调用）。
    pub fn store(&self, v: T) {
        let s = self.version.load(Ordering::Relaxed);
        self.version.store(s.wrapping_add(1), Ordering::Relaxed); // 奇数：写入中
                                                                  // 写入前的发布语义：读者不应在版本已翻转为奇数前看到新数据
        fence(Ordering::Release);
        // 安全性：读者以 read_volatile 并发读取；整块写入可能撕裂，
        // 但版本协议保证读者会丢弃撕裂视图
        unsafe { ptr::write_volatile(self.data.get(), v) };
        fence(Ordering::Release);
        self.version.store(s.wrapping_add(2), Ordering::Release); // 偶数：完成
    }

    /// 读者：一致性快照（写进行中或写入并发时重试）。
    pub fn load(&self) -> T {
        loop {
            let s1 = self.version.load(Ordering::Acquire);
            if s1 & 1 == 1 {
                std::hint::spin_loop();
                continue;
            }
            // 安全性：read_volatile 并发于写者的 write_volatile；
            // 撕裂可能性由下方版本比对排除
            let v = unsafe { ptr::read_volatile(self.data.get()) };
            fence(Ordering::Acquire);
            let s2 = self.version.load(Ordering::Relaxed);
            if s1 == s2 {
                return v;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Clone, Copy, Default, PartialEq, Debug)]
    struct Pair {
        a: u64,
        b: u64,
    }

    #[test]
    fn basic_store_load() {
        let l = SeqLock::new(Pair::default());
        assert_eq!(l.load(), Pair::default());
        l.store(Pair { a: 1, b: 1 });
        assert_eq!(l.load(), Pair { a: 1, b: 1 });
    }

    #[test]
    fn concurrent_reader_never_sees_tear() {
        let l = Arc::new(SeqLock::new(Pair { a: 0, b: 0 }));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let writer = {
            let (l, stop) = (Arc::clone(&l), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    i += 1;
                    l.store(Pair { a: i, b: i }); // 不变式：a == b
                }
                i
            })
        };
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (l, stop) = (Arc::clone(&l), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut checked = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let p = l.load();
                        assert_eq!(p.a, p.b, "读者观察到撕裂写入");
                        checked += 1;
                    }
                    checked
                })
            })
            .collect();

        std::thread::sleep(Duration::from_millis(200));
        stop.store(true, Ordering::Relaxed);
        let writes = writer.join().unwrap();
        let reads: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(
            writes > 0 && reads > 0,
            "并发读写应有进展：writes={writes} reads={reads}"
        );
    }
}
