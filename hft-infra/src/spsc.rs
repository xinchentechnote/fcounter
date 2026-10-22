//! 有界单生产者单消费者环（Lamport 队列）。
//!
//! * head/tail 各独占 cache line，生产者侧缓存对侧 head、消费者侧缓存对侧 tail，
//!   稳态下两侧零原子竞争（各自的 Release/Acquire 仅在环边界可见）
//! * 容量为 2 的幂，索引掩码取模
//! * 热路径零分配、永不阻塞；满即拒绝（返回 false/0）。
//!   **覆盖模式未实现**：覆盖需要生产者改写 head，破坏 SPSC 单写者不变量，
//!   属 SPMC/日志环形缓冲的设计——如需再引入独立结构
//! * 安全边界：API 安全，内部槽访问依赖「同一时刻一个槽只被一侧触碰」的索引协议

#![allow(unsafe_code)]

use core::cell::{Cell, UnsafeCell};
use core::sync::atomic::{AtomicUsize, Ordering};

/// cache line 对齐包装（每个字段独占一行，防 false sharing）。
#[repr(C, align(64))]
/// cache line 对齐包装（每个字段独占一行，防 false sharing）。
pub struct Padded<T>(pub T);

#[repr(C, align(64))]
struct HeadLine {
    head: AtomicUsize,
}

#[repr(C, align(64))]
struct TailLine {
    tail: AtomicUsize,
}

/// SPSC 环本体：`Arc<SpscRing<T>>` 共享，一侧调 `push*`、另一侧调 `pop*`。
///
/// 契约：**同一时刻只能存在一个生产者线程与一个消费者线程**（编译期无法表达，违约为数据竞争）。
pub struct SpscRing<T> {
    cap: usize,
    mask: usize,
    /// 消费者独占写
    head_line: HeadLine,
    /// 消费者私有缓存（生产者缓存的 tail 同理，见 tail_line）
    cached_tail: Padded<Cell<usize>>,
    /// 生产者独占写
    tail_line: TailLine,
    /// 生产者私有缓存
    cached_head: Padded<Cell<usize>>,
    /// 槽缓冲：UnsafeCell + 索引协议（同一时刻一槽仅一侧触碰）
    buf: UnsafeCell<Box<[T]>>,
}

// 安全性：T 跨线程传递，仅需 Send；索引协议保证槽不并发访问
unsafe impl<T: Send> Sync for SpscRing<T> {}

impl<T: Copy + Default> SpscRing<T> {
    /// 容量必须为 2 的幂。
    pub fn with_capacity_pow2(cap: usize) -> Self {
        assert!(cap > 0 && cap.is_power_of_two(), "容量必须为 2 的幂：{cap}");
        SpscRing {
            cap,
            mask: cap - 1,
            head_line: HeadLine {
                head: AtomicUsize::new(0),
            },
            cached_tail: Padded(Cell::new(0)),
            tail_line: TailLine {
                tail: AtomicUsize::new(0),
            },
            cached_head: Padded(Cell::new(0)),
            buf: UnsafeCell::new(vec![T::default(); cap].into_boxed_slice()),
        }
    }

    /// 环容量。
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// 生产者：压入单元素；满则拒绝返回 false。
    #[inline]
    pub fn push(&self, v: T) -> bool {
        let tail = self.tail_line.tail.load(Ordering::Relaxed);
        let mut head = self.cached_head.0.get();
        if tail.wrapping_sub(head) >= self.cap {
            head = self.head_line.head.load(Ordering::Acquire);
            self.cached_head.0.set(head);
            if tail.wrapping_sub(head) >= self.cap {
                return false;
            }
        }
        self.slot(tail, v);
        self.tail_line
            .tail
            .store(tail.wrapping_add(1), Ordering::Release);
        true
    }

    /// 生产者：批量压入，返回成功条数（受剩余空间限制）。
    #[inline]
    pub fn push_slice(&self, src: &[T]) -> usize {
        let tail = self.tail_line.tail.load(Ordering::Relaxed);
        let mut head = self.cached_head.0.get();
        let used = tail.wrapping_sub(head);
        if used >= self.cap || used + src.len() > self.cap {
            head = self.head_line.head.load(Ordering::Acquire);
            self.cached_head.0.set(head);
        }
        let space = self.cap - tail.wrapping_sub(head);
        let n = src.len().min(space);
        for (i, &v) in src.iter().take(n).enumerate() {
            self.slot(tail.wrapping_add(i), v);
        }
        if n > 0 {
            self.tail_line
                .tail
                .store(tail.wrapping_add(n), Ordering::Release);
        }
        n
    }

    /// 消费者：弹出单元素；空返回 None。
    #[inline]
    pub fn pop(&self) -> Option<T> {
        let head = self.head_line.head.load(Ordering::Relaxed);
        let mut tail = self.cached_tail.0.get();
        if head == tail {
            tail = self.tail_line.tail.load(Ordering::Acquire);
            self.cached_tail.0.set(tail);
            if head == tail {
                return None;
            }
        }
        let v = self.read_slot(head);
        self.head_line
            .head
            .store(head.wrapping_add(1), Ordering::Release);
        Some(v)
    }

    /// 消费者：批量弹出至 `dst`，返回实际条数。
    #[inline]
    pub fn pop_slice(&self, dst: &mut [T]) -> usize {
        let head = self.head_line.head.load(Ordering::Relaxed);
        let mut tail = self.cached_tail.0.get();
        if head == tail {
            tail = self.tail_line.tail.load(Ordering::Acquire);
            self.cached_tail.0.set(tail);
            if head == tail {
                return 0;
            }
        }
        let n = dst.len().min(tail.wrapping_sub(head));
        for (i, d) in dst.iter_mut().take(n).enumerate() {
            *d = self.read_slot(head.wrapping_add(i));
        }
        if n > 0 {
            self.head_line
                .head
                .store(head.wrapping_add(n), Ordering::Release);
        }
        n
    }

    /// 消费者视角的当前长度（下界近似）。
    pub fn len(&self) -> usize {
        let head = self.head_line.head.load(Ordering::Relaxed);
        let tail = self.tail_line.tail.load(Ordering::Acquire);
        tail.wrapping_sub(head)
    }

    /// 消费者视角是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 生产者视角的剩余空间（上界近似）。
    pub fn free_space(&self) -> usize {
        let tail = self.tail_line.tail.load(Ordering::Relaxed);
        let head = self.head_line.head.load(Ordering::Acquire);
        self.cap - tail.wrapping_sub(head)
    }

    #[inline]
    fn slot(&self, idx: usize, v: T) {
        // 安全性：idx 掩码后必然在界内；该槽由索引协议保证此刻仅生产者可写
        unsafe {
            (*self.buf.get())[idx & self.mask] = v;
        }
    }

    #[inline]
    fn read_slot(&self, idx: usize) -> T {
        // 安全性：同上，此刻仅消费者可读
        unsafe { (*self.buf.get())[idx & self.mask] }
    }
}

/// 生产者端句柄（语义约束辅助，底层仍走 `SpscRing::push*`）。
pub struct Producer<'a, T> {
    ring: &'a SpscRing<T>,
}

/// 消费者端句柄。
pub struct Consumer<'a, T> {
    ring: &'a SpscRing<T>,
}

impl<T: Copy + Default> SpscRing<T> {
    /// 拆分生产者/消费者句柄（表达单侧所有权的意图；不改变运行时契约）。
    pub fn split(&self) -> (Producer<'_, T>, Consumer<'_, T>) {
        (Producer { ring: self }, Consumer { ring: self })
    }
}

impl<T: Copy + Default> Producer<'_, T> {
    /// 生产者：压入单元素；满则拒绝返回 false。
    #[inline]
    pub fn push(&self, v: T) -> bool {
        self.ring.push(v)
    }

    /// 生产者：批量压入，返回成功条数。
    #[inline]
    pub fn push_slice(&self, src: &[T]) -> usize {
        self.ring.push_slice(src)
    }
}

impl<T: Copy + Default> Consumer<'_, T> {
    /// 消费者：弹出单元素；空返回 None。
    #[inline]
    pub fn pop(&self) -> Option<T> {
        self.ring.pop()
    }

    /// 消费者：批量弹出至 `dst`，返回实际条数。
    #[inline]
    pub fn pop_slice(&self, dst: &mut [T]) -> usize {
        self.ring.pop_slice(dst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn single_thread_fifo() {
        let r = SpscRing::<u64>::with_capacity_pow2(4);
        assert!(r.push(1) && r.push(2) && r.push(3) && r.push(4));
        assert!(!r.push(5), "满即拒绝");
        assert_eq!(r.pop(), Some(1));
        assert!(r.push(5));
        assert_eq!(r.pop(), Some(2));
        assert_eq!(r.len(), 3);
    }

    #[test]
    fn bulk_roundtrip() {
        let r = SpscRing::<u32>::with_capacity_pow2(8);
        let src: Vec<u32> = (0..20).collect();
        let (mut pushed, mut consumed) = (0usize, 0usize);
        while consumed < src.len() {
            pushed += r.push_slice(&src[pushed..]);
            let mut dst = [0u32; 4];
            let got = r.pop_slice(&mut dst);
            assert_eq!(&dst[..got], &src[consumed..consumed + got]);
            consumed += got;
        }
        assert_eq!(pushed, src.len());
        assert!(r.is_empty());
    }

    #[test]
    fn cross_thread_order_and_full_reject() {
        // 确定性设计：消费者持闸到生产者首次「满拒」后才放行——拒绝必然发生，
        // 不依赖两线程速度差的时序侥幸
        let ring = Arc::new(SpscRing::<u64>::with_capacity_pow2(1024));
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let prod = {
            let ring = Arc::clone(&ring);
            std::thread::spawn(move || {
                let mut rejected = 0u64;
                let mut first_reject_signaled = false;
                for i in 0..100_000u64 {
                    while !ring.push(i) {
                        rejected += 1;
                        if !first_reject_signaled {
                            first_reject_signaled = true;
                            tx.send(()).unwrap(); // 放行消费者
                        }
                        std::hint::spin_loop();
                    }
                }
                rejected
            })
        };
        let cons = {
            let ring = Arc::clone(&ring);
            std::thread::spawn(move || {
                rx.recv().unwrap(); // 等待首次满拒
                let mut expect = 0u64;
                while expect < 100_000 {
                    if let Some(v) = ring.pop() {
                        assert_eq!(v, expect, "FIFO 顺序破坏");
                        expect += 1;
                    } else {
                        std::hint::spin_loop();
                    }
                }
            })
        };
        let rejected = prod.join().unwrap();
        cons.join().unwrap();
        assert!(rejected > 0, "消费者持闸下必然发生拒绝后重试");
    }

    #[test]
    fn split_handles() {
        let r = SpscRing::<u8>::with_capacity_pow2(4);
        let (p, c) = r.split();
        assert!(p.push(9));
        assert_eq!(c.pop(), Some(9));
    }
}
