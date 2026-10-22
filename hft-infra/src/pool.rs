//! 预分配对象池（u32 句柄化，杜绝热路径分配）。
//!
//! 面向**单线程拥有**的场景（如 Core 线程的订单槽位池）：无原子操作。
//! 句柄为纯索引，不含代数（generation）：释放后重用同一句柄，
//! 持有旧句柄的代码可能读到新对象（ABA）——调用方需保证句柄生命周期纪律
//! （v0 约定：句柄仅在拥有者线程内部流转）。

/// 固定容量对象池。
pub struct MemPool<T> {
    slots: Box<[T]>,
    /// 空闲槽索引栈（栈顶在尾部）
    free: Vec<u32>,
}

impl<T: Copy + Default> MemPool<T> {
    /// 启动期预分配 `cap` 个槽（立即落地全部内存）。
    pub fn with_capacity(cap: usize) -> Self {
        let mut free = Vec::with_capacity(cap);
        for i in (0..cap as u32).rev() {
            free.push(i);
        }
        MemPool {
            slots: vec![T::default(); cap].into_boxed_slice(),
            free,
        }
    }

    /// 池容量。
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// 当前空闲槽位数。
    pub fn free_count(&self) -> usize {
        self.free.len()
    }

    /// 放入对象，返回句柄；池满返回 None（不分配、不阻塞）。
    #[inline]
    pub fn put(&mut self, v: T) -> Option<u32> {
        let h = self.free.pop()?;
        self.slots[h as usize] = v;
        Some(h)
    }

    /// 归还句柄；重复归还同一句柄为调用方契约违规（将导致同一索引二次入栈）。
    #[inline]
    pub fn free(&mut self, h: u32) {
        debug_assert!((h as usize) < self.slots.len(), "句柄越界：{h}");
        self.free.push(h);
    }

    #[inline]
    /// 按句柄只读访问。
    pub fn get(&self, h: u32) -> &T {
        &self.slots[h as usize]
    }

    #[inline]
    /// 按句柄可变访问。
    pub fn get_mut(&mut self, h: u32) -> &mut T {
        &mut self.slots[h as usize]
    }

    /// 取出并立即读值（常用路径的便捷组合）。
    #[inline]
    pub fn with<R>(&self, h: u32, f: impl FnOnce(&T) -> R) -> R {
        f(&self.slots[h as usize])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_get_free_cycle() {
        let mut p = MemPool::<u64>::with_capacity(2);
        let a = p.put(11).unwrap();
        let b = p.put(22).unwrap();
        assert!(p.put(33).is_none(), "满即拒绝");
        assert_eq!(p.get(a), &11);
        assert_eq!(p.get(b), &22);
        p.free(a);
        let c = p.put(33).unwrap();
        assert_eq!(c, a, "LIFO 重用");
        assert_eq!(p.get(c), &33);
        assert_eq!(p.free_count(), 0);
    }
}
