//! # counter-wal
//!
//! 柜台 Write-Ahead Log（counter-design.md §3.7，M6）。
//!
//! * **组提交持久化语义**：交易所仍是订单状态最终事实源；每批记录写入后执行
//!   `sync_data`，进程可在最近一次成功组提交边界恢复
//! * 记录集（[`WalRecord`]）：入金 / 申报（含冻结）/ 成交（含结算）/ 终态（含释放）/ 日切——
//!   重放这些操作即可重建 OrderManager 的资金/持仓/订单/成交全部状态
//! * 帧格式：`type(1B) + payload_len(4B LE) + payload + crc32c(4B LE)`
//!   （CRC-32C 复用 flexbin）；**尾部截断恢复**：最后一条不完整/校验失败即丢弃
//! * 写入：[`WalWriter`] 内存队列 + 后台组提交刷盘线程（间隔可配），热路径仅入队；
//!   [`WalWriter::flush_now`] 同步刷（停机/测试）
//! * 日切：[`WalWriter::rotate`] 归档旧文件（rename `.YYYYMMDD`）

#![deny(unsafe_code)]
#![deny(missing_docs)]

use flexbin::crc::crc32c;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// 帧头长度（type 1 + len 4）。
pub const HEADER_LEN: usize = 5;
/// CRC 尾长。
pub const CRC_LEN: usize = 4;
/// 文件头 magic（8B）：写入于文件起始；读取不匹配即拒——记录布局变更后旧文件
/// 按新布局解析时帧长与 CRC 仍可能通过，静默错读比崩溃更糟。非兼容层。
pub const MAGIC: [u8; 8] = *b"FCWAL1.0";

/// WAL 记录（业务事实，重放可重建全部状态）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalRecord {
    /// 入金（盘前初始化）
    Deposit {
        /// 金额（定点）
        amount: i64,
    },
    /// 申报受理（含资金/持仓冻结）
    OrderSubmitted {
        /// 订单号
        cl_ord_id: u64,
        /// 市场（0=无 1=沪 2=深；订单表键含市场）
        market: u8,
        /// 证券
        security_id: u32,
        /// 方向 1=买 2=卖
        side: u8,
        /// 委托价（定点）
        price: i64,
        /// 数量
        qty: i64,
    },
    /// 成交（含 ledger 结算 + ExecID 分配）
    Trade {
        /// 订单号
        cl_ord_id: u64,
        /// 市场
        market: u8,
        /// 柜台成交编号
        exec_id: u64,
        /// 成交量
        qty: i64,
        /// 成交价（定点）
        px: i64,
        /// 交易所回报时间
        ts: i64,
    },
    /// 订单终态（撤单成功/拒绝）：释放剩余冻结；kind 4=撤销 8=拒绝
    OrderFinal {
        /// 订单号
        cl_ord_id: u64,
        /// 市场
        market: u8,
        /// 终态类型（4/8）
        kind: u8,
        /// 释放的剩余数量
        leaves: i64,
    },
    /// 日切（T+1 晋升 + 缓存清空）
    DayRoll,
}

/// 编码记录：`type(1B) + payload`（不含帧头/CRC——由帧层统一处理）。
fn encode_record(r: &WalRecord, out: &mut Vec<u8>) {
    match r {
        WalRecord::Deposit { amount } => {
            out.push(5);
            out.extend_from_slice(&amount.to_le_bytes());
        }
        WalRecord::OrderSubmitted {
            cl_ord_id,
            market,
            security_id,
            side,
            price,
            qty,
        } => {
            out.push(1);
            out.extend_from_slice(&cl_ord_id.to_le_bytes());
            out.push(*market);
            out.extend_from_slice(&security_id.to_le_bytes());
            out.push(*side);
            out.extend_from_slice(&price.to_le_bytes());
            out.extend_from_slice(&qty.to_le_bytes());
        }
        WalRecord::Trade {
            cl_ord_id,
            market,
            exec_id,
            qty,
            px,
            ts,
        } => {
            out.push(2);
            out.extend_from_slice(&cl_ord_id.to_le_bytes());
            out.push(*market);
            out.extend_from_slice(&exec_id.to_le_bytes());
            out.extend_from_slice(&qty.to_le_bytes());
            out.extend_from_slice(&px.to_le_bytes());
            out.extend_from_slice(&ts.to_le_bytes());
        }
        WalRecord::OrderFinal {
            cl_ord_id,
            market,
            kind,
            leaves,
        } => {
            out.push(3);
            out.extend_from_slice(&cl_ord_id.to_le_bytes());
            out.push(*market);
            out.push(*kind);
            out.extend_from_slice(&leaves.to_le_bytes());
        }
        WalRecord::DayRoll => {
            out.push(4);
        }
    }
}

/// 解码记录（`type + payload`；非法 type 或长度返回 None）。
fn decode_record(t: u8, body: &[u8]) -> Option<WalRecord> {
    match t {
        4 => Some(WalRecord::DayRoll),
        5 => Some(WalRecord::Deposit {
            amount: i64::from_le_bytes(body.try_into().ok()?),
        }),
        1 => {
            if body.len() != 30 {
                return None;
            }
            Some(WalRecord::OrderSubmitted {
                cl_ord_id: u64::from_le_bytes(body[0..8].try_into().ok()?),
                market: body[8],
                security_id: u32::from_le_bytes(body[9..13].try_into().ok()?),
                side: body[13],
                price: i64::from_le_bytes(body[14..22].try_into().ok()?),
                qty: i64::from_le_bytes(body[22..30].try_into().ok()?),
            })
        }
        2 => {
            if body.len() != 41 {
                return None;
            }
            Some(WalRecord::Trade {
                cl_ord_id: u64::from_le_bytes(body[0..8].try_into().ok()?),
                market: body[8],
                exec_id: u64::from_le_bytes(body[9..17].try_into().ok()?),
                qty: i64::from_le_bytes(body[17..25].try_into().ok()?),
                px: i64::from_le_bytes(body[25..33].try_into().ok()?),
                ts: i64::from_le_bytes(body[33..41].try_into().ok()?),
            })
        }
        3 => {
            if body.len() != 18 {
                return None;
            }
            Some(WalRecord::OrderFinal {
                cl_ord_id: u64::from_le_bytes(body[0..8].try_into().ok()?),
                market: body[8],
                kind: body[9],
                leaves: i64::from_le_bytes(body[10..18].try_into().ok()?),
            })
        }
        _ => None,
    }
}

/// 编码整帧（type + len + payload + crc32c）。
fn encode_frame(r: &WalRecord, out: &mut Vec<u8>) {
    let start = out.len();
    encode_record(r, out);
    // payload = type(1) + body；帧 = type + len(body) + body + crc32c(前 5+len 字节)
    let payload = &out[start..];
    let body_len = (payload.len() - 1) as u32;
    let mut frame = Vec::with_capacity(HEADER_LEN + body_len as usize + CRC_LEN);
    frame.push(payload[0]);
    frame.extend_from_slice(&body_len.to_le_bytes());
    frame.extend_from_slice(&payload[1..]);
    let crc = crc32c(&frame);
    frame.extend_from_slice(&crc.to_le_bytes());
    out.truncate(start);
    out.extend_from_slice(&frame);
}

/// 从缓冲区解一帧；返回 `(记录, 消费字节数)`；不完整/校验失败返回 None。
fn decode_frame(buf: &[u8]) -> Option<(WalRecord, usize)> {
    if buf.len() < HEADER_LEN {
        return None;
    }
    let len = u32::from_le_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
    let total = HEADER_LEN + len + CRC_LEN;
    if buf.len() < total {
        return None; // 尾部截断
    }
    // CRC 覆盖 type + len + body（即前 HEADER_LEN+len 字节）
    let crc_stored = u32::from_le_bytes(buf[HEADER_LEN + len..total].try_into().ok()?);
    let crc_actual = crc32c(&buf[..HEADER_LEN + len]);
    if crc_stored != crc_actual {
        return None; // 校验失败（写入中断）
    }
    let rec = decode_record(buf[0], &buf[5..HEADER_LEN + len])?;
    Some((rec, total))
}

/// WAL 写入器：内存队列 + 后台组提交线程。
pub struct WalWriter {
    file: Mutex<File>,
    queue: Arc<(Mutex<Vec<Vec<u8>>>, AtomicBool)>,
    error: Arc<Mutex<Option<String>>>,
    handle: Option<std::thread::JoinHandle<()>>,
    path: PathBuf,
}

type Queue = Arc<(Mutex<Vec<Vec<u8>>>, AtomicBool)>;

impl WalWriter {
    /// 刷盘线程主体：组提交 batch 写文件。
    ///
    /// 退出语义（缺陷修复）：stop 置位后**排空手中及队列残余批次再退出**——
    /// 保证 stop 前入队的记录全部按入队顺序落盘（前置条件：调用 stop 前生产方已停）。
    fn spawn_flusher(
        queue: Queue,
        error: Arc<Mutex<Option<String>>>,
        mut file: File,
        flush_interval_ms: u64,
    ) -> std::thread::JoinHandle<()> {
        std::thread::Builder::new()
            .name("wal-flush".to_string())
            .spawn(move || {
                let (q, stop) = (&queue.0, &queue.1);
                loop {
                    let batch: Vec<Vec<u8>> = {
                        let mut q = q.lock().unwrap();
                        std::mem::take(&mut *q)
                    };
                    if !batch.is_empty() {
                        let result = (|| -> io::Result<()> {
                            for frame in &batch {
                                file.write_all(frame)?;
                            }
                            // File 本身无用户态缓冲；sync_data 建立明确的组提交持久化边界。
                            file.sync_data()
                        })();
                        if let Err(e) = result {
                            *error.lock().unwrap() = Some(e.to_string());
                            stop.store(true, Ordering::Release);
                            return;
                        }
                    }
                    if stop.load(Ordering::Acquire) {
                        // 排空退出：队列已空（生产方已停）才允许返回
                        if q.lock().unwrap().is_empty() {
                            return;
                        }
                    }
                    std::thread::sleep(Duration::from_millis(flush_interval_ms.max(1)));
                }
            })
            .expect("wal-flush 线程创建失败")
    }

    /// 打开/创建 WAL 文件并启动刷盘线程（`flush_interval_ms` 组提交间隔）。
    ///
    /// 新建（空）文件写入文件头 magic；已存在的文件校验 magic，不匹配即拒绝——
    /// 防止记录布局变更后旧文件被静默错读。
    pub fn open(path: impl AsRef<Path>, flush_interval_ms: u64) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;
        ensure_magic(&mut file)?;
        let queue = Arc::new((Mutex::new(Vec::new()), AtomicBool::new(false)));
        let error = Arc::new(Mutex::new(None));
        let handle = Self::spawn_flusher(
            Arc::clone(&queue),
            Arc::clone(&error),
            file.try_clone()?,
            flush_interval_ms,
        );
        Ok(WalWriter {
            file: Mutex::new(file),
            queue,
            error,
            handle: Some(handle),
            path,
        })
    }

    /// 追加记录（热路径：入队即返回；刷盘由后台线程组提交）。
    pub fn append(&self, r: &WalRecord) {
        let mut frame = Vec::with_capacity(64);
        encode_frame(r, &mut frame);
        self.queue.0.lock().unwrap().push(frame);
    }

    /// 检查后台组提交线程是否发生 I/O 错误。
    ///
    /// 调用方应在事件循环中轮询；返回错误后必须停止接收新申报，不能降级为无 WAL 运行。
    pub fn check_health(&self) -> std::io::Result<()> {
        match self.error.lock().unwrap().as_ref() {
            Some(message) => Err(io::Error::other(message.clone())),
            None => Ok(()),
        }
    }

    /// 同步刷净队列（停机前调用；此后 append 的记录在下次 flush/stop 落盘）。
    pub fn flush_now(&self) -> std::io::Result<()> {
        let batch: Vec<Vec<u8>> = {
            let mut q = self.queue.0.lock().unwrap();
            std::mem::take(&mut *q)
        };
        let mut file = self.file.lock().unwrap();
        for f in &batch {
            file.write_all(f)?;
        }
        file.sync_data()
    }

    /// 日切归档：关闭当前文件并 rename 为 `.归档后缀`，新开空文件继续。
    ///
    /// 缺陷修复：必须**先停刷盘线程**（退出前排空其手中批次）再同步刷净——
    /// 原实现 `flush_now` 与存活的刷盘线程并发写同一文件，批次可乱序落盘，
    /// 归档重放会丢成交（Trade 先于 OrderSubmitted 即被丢弃）。
    pub fn rotate(&mut self, archive_suffix: &str) -> std::io::Result<()> {
        self.stop_flusher();
        self.check_health()?;
        self.flush_now()?;
        // 刷盘线程已退出，rename 后重开文件继续（新文件写入 magic）
        let archived = self.path.with_extension(archive_suffix);
        std::fs::rename(&self.path, &archived)?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&self.path)?;
        ensure_magic(&mut file)?;
        let flusher_file = file.try_clone()?;
        self.file = Mutex::new(file);
        // 重启刷盘线程（重置 stop 标志）
        self.queue.1.store(false, Ordering::Release);
        self.handle = Some(Self::spawn_flusher(
            Arc::clone(&self.queue),
            Arc::clone(&self.error),
            flusher_file,
            2,
        ));
        Ok(())
    }

    fn stop_flusher(&mut self) {
        // 先置 stop 再 join——刷盘线程排空手中批次后退出（见 spawn_flusher）
        self.queue.1.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }

    /// 停机：停刷盘线程（排空）→ 刷净队列 → `sync_data`。文件内顺序 = 入队顺序。
    pub fn stop(&mut self) -> std::io::Result<()> {
        self.stop_flusher();
        let flush_result = self.flush_now();
        let health_result = self.check_health();
        flush_result.and(health_result)
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        // stop（先停线程排空再刷净）：保证 drop 后文件内顺序 = 入队顺序，
        // 且刷盘线程不泄漏（原实现仅 flush_now，与存活的刷盘线程可乱序）
        let _ = self.stop();
    }
}

/// 确保文件起始为 magic：空文件写入；已存在文件校验，不匹配即拒绝（fail-fast）。
fn ensure_magic(file: &mut File) -> std::io::Result<()> {
    let len = file.metadata()?.len();
    if len == 0 {
        use std::io::Seek;
        file.seek(std::io::SeekFrom::Start(0))?;
        file.write_all(&MAGIC)?;
        return file.sync_data();
    }
    let mut head = [0u8; MAGIC.len()];
    use std::io::Seek;
    file.seek(std::io::SeekFrom::Start(0))?;
    file.read_exact(&mut head)?;
    if head != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "WAL 文件头不匹配（旧版格式或损坏）：升级后旧 WAL 不可读，请删除或先以旧版日切归档",
        ));
    }
    Ok(())
}

/// 剥离并校验缓冲起始的 magic；空缓冲原样返回，不匹配即拒绝。
fn strip_magic(buf: &[u8]) -> std::io::Result<&[u8]> {
    if buf.is_empty() {
        return Ok(buf);
    }
    if buf.len() < MAGIC.len() || buf[..MAGIC.len()] != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "WAL 文件头不匹配（旧版格式或损坏）：升级后旧 WAL 不可读，请删除或先以旧版日切归档",
        ));
    }
    Ok(&buf[MAGIC.len()..])
}

/// 顺序读取整个 WAL 文件，重放记录。
///
/// **截断恢复**：最后一条不完整或校验失败时静默丢弃（返回之前的有效记录）。
pub fn read_all(path: impl AsRef<Path>) -> std::io::Result<Vec<WalRecord>> {
    let mut file = File::open(path)?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    Ok(decode_prefix(strip_magic(&buf)?).0)
}

/// 恢复启动用读取：返回有效记录，并把损坏/不完整尾部截断到最后一个有效帧边界。
///
/// 仅忽略坏尾但不截断会让后续 append 落在坏帧之后，下一次恢复仍在同一坏帧停止，
/// 从而永久看不到新记录。本函数在返回前执行 `set_len + sync_data`，确保后续追加从
/// 有效前缀末尾继续。返回值第二项是被截断的字节数。
pub fn read_all_and_repair(path: impl AsRef<Path>) -> std::io::Result<(Vec<WalRecord>, u64)> {
    let path = path.as_ref();
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    let body = strip_magic(&buf)?;
    let offset = buf.len() - body.len(); // magic 长度（0 或 8）
    let (records, valid_len) = decode_prefix(body);
    if buf.len() > offset && valid_len == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "WAL 非空但首帧无效，拒绝按首次启动恢复",
        ));
    }
    let truncated = (body.len() - valid_len) as u64;
    if truncated > 0 {
        file.set_len((offset + valid_len) as u64)?;
        file.sync_data()?;
    }
    Ok((records, truncated))
}

/// BufReader 版读取（大文件场景，语义同 [`read_all`]）。
pub fn read_all_buffered(path: impl AsRef<Path>) -> std::io::Result<Vec<WalRecord>> {
    let mut file = BufReader::new(File::open(path)?);
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    Ok(decode_prefix(strip_magic(&buf)?).0)
}

fn decode_prefix(buf: &[u8]) -> (Vec<WalRecord>, usize) {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        match decode_frame(&buf[pos..]) {
            Some((r, n)) => {
                out.push(r);
                pos += n;
            }
            None => break,
        }
    }
    (out, pos)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec_submit(cl: u64) -> WalRecord {
        WalRecord::OrderSubmitted {
            cl_ord_id: cl,
            market: 1,
            security_id: 600519,
            side: 1,
            price: 17_000_000,
            qty: 100,
        }
    }

    #[test]
    fn record_roundtrip() {
        let records = [
            WalRecord::Deposit { amount: 1_000_000 },
            rec_submit(1),
            WalRecord::Trade {
                cl_ord_id: 1,
                market: 1,
                exec_id: 1,
                qty: 100,
                px: 17_000_000,
                ts: 42,
            },
            WalRecord::OrderFinal {
                cl_ord_id: 2,
                market: 2,
                kind: 8,
                leaves: 300,
            },
            WalRecord::DayRoll,
        ];
        for r in &records {
            let mut buf = Vec::new();
            encode_frame(r, &mut buf);
            let (back, n) = decode_frame(&buf).unwrap();
            assert_eq!(n, buf.len());
            assert_eq!(&back, r);
        }
    }

    #[test]
    fn corrupted_frame_dropped() {
        let mut buf = Vec::new();
        encode_frame(&rec_submit(1), &mut buf);
        // 破坏 CRC（最后一字节）
        let len = buf.len();
        buf[len - 1] ^= 0xFF;
        assert!(decode_frame(&buf).is_none());
    }

    #[test]
    fn truncated_tail_dropped() {
        let mut buf = Vec::new();
        encode_frame(&rec_submit(1), &mut buf);
        encode_frame(&rec_submit(2), &mut buf);
        // 模拟崩溃：截断第二帧中部
        let cut = buf.len() - 3;
        buf.truncate(cut);
        let records = read_all_from_mem(&buf);
        assert_eq!(records, vec![rec_submit(1)], "截断帧丢弃");
    }

    fn read_all_from_mem(buf: &[u8]) -> Vec<WalRecord> {
        let mut pos = 0usize;
        let mut out = Vec::new();
        while pos < buf.len() {
            match decode_frame(&buf[pos..]) {
                Some((r, n)) => {
                    out.push(r);
                    pos += n;
                }
                None => break,
            }
        }
        out
    }

    #[test]
    fn writer_reopen_roundtrip() {
        let dir = std::env::temp_dir().join("wal-test-roundtrip");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        let _ = std::fs::remove_file(&path);

        {
            let mut w = WalWriter::open(&path, 1).unwrap();
            w.append(&WalRecord::Deposit { amount: 5 });
            w.append(&rec_submit(9));
            w.stop().unwrap();
        }
        let records = read_all(&path).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0], WalRecord::Deposit { amount: 5 });
        assert_eq!(records[1], rec_submit(9));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn recovery_repairs_truncated_tail_before_future_appends() {
        let dir = std::env::temp_dir().join("wal-test-repair-tail");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        let _ = std::fs::remove_file(&path);

        let mut first = Vec::new();
        first.extend_from_slice(&MAGIC);
        encode_frame(&rec_submit(1), &mut first);
        let valid_len = first.len();
        encode_frame(&rec_submit(2), &mut first);
        first.truncate(first.len() - 3);
        std::fs::write(&path, &first).unwrap();

        let (records, truncated) = read_all_and_repair(&path).unwrap();
        assert_eq!(records, vec![rec_submit(1)]);
        assert_eq!(truncated as usize, first.len() - valid_len);
        assert_eq!(std::fs::metadata(&path).unwrap().len() as usize, valid_len);

        let mut writer = WalWriter::open(&path, 1).unwrap();
        writer.append(&rec_submit(3));
        writer.stop().unwrap();
        assert_eq!(read_all(&path).unwrap(), vec![rec_submit(1), rec_submit(3)]);
        let _ = std::fs::remove_file(&path);
    }

    /// 非 magic 开头的文件（旧版格式/损坏）一律 InvalidData 拒绝，且内容不被改动。
    #[test]
    fn recovery_rejects_nonempty_wal_without_valid_prefix() {
        let dir = std::env::temp_dir().join("wal-test-invalid-prefix");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        std::fs::write(&path, b"not-a-wal").unwrap();
        let error = read_all_and_repair(&path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&path).unwrap(), b"not-a-wal");
        let _ = std::fs::remove_file(&path);
    }

    /// 新建文件写入 magic；重开校验通过。
    #[test]
    fn magic_written_on_create() {
        let dir = std::env::temp_dir().join("wal-test-magic");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        let _ = std::fs::remove_file(&path);

        let mut w = WalWriter::open(&path, 1).unwrap();
        w.append(&rec_submit(1));
        w.stop().unwrap();
        let raw = std::fs::read(&path).unwrap();
        assert!(raw.len() > MAGIC.len());
        assert_eq!(&raw[..MAGIC.len()], &MAGIC);
        assert_eq!(read_all(&path).unwrap(), vec![rec_submit(1)]);
        // 重开：magic 校验通过
        let mut w2 = WalWriter::open(&path, 1).unwrap();
        w2.append(&rec_submit(2));
        w2.stop().unwrap();
        assert_eq!(read_all(&path).unwrap(), vec![rec_submit(1), rec_submit(2)]);
        let _ = std::fs::remove_file(&path);
    }

    /// 布局变更后旧文件按新布局解析仍可能帧 CRC 通过——magic 拦截这种静默错读。
    #[test]
    fn legacy_wal_rejected_by_magic() {
        let dir = std::env::temp_dir().join("wal-test-legacy");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        // 旧布局帧（无 magic 起始）+ 伪装文件头
        let mut raw = b"OLDFMT!".to_vec();
        encode_frame(&rec_submit(1), &mut raw);
        std::fs::write(&path, &raw).unwrap();
        let error = read_all(&path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rotate_archives() {
        let dir = std::env::temp_dir().join("wal-test-rotate");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        let archived = dir.join("wal.archive");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&archived);

        let mut w = WalWriter::open(&path, 1).unwrap();
        w.append(&rec_submit(1));
        w.rotate("archive").unwrap();
        w.append(&rec_submit(2));
        w.stop().unwrap();

        assert!(archived.exists(), "归档文件存在");
        assert_eq!(read_all(&archived).unwrap(), vec![rec_submit(1)]);
        assert_eq!(read_all(&path).unwrap(), vec![rec_submit(2)]);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&archived);
    }

    /// 缺陷回归：归档与停机后，文件内记录顺序必须与入队顺序一致。
    ///
    /// 原实现 `rotate`/`stop` 先 `flush_now` 再停刷盘线程——两者并发写同一文件，
    /// 批次可乱序落盘；归档重放时 Trade 先于 OrderSubmitted 即被丢弃（丢成交）。
    #[test]
    fn archive_and_stop_preserve_append_order() {
        let dir = std::env::temp_dir().join("wal-test-order");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal.bin");
        let archived = dir.join("wal.day");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&archived);

        const N: i64 = 60;
        let amounts = |recs: &[WalRecord]| -> Vec<i64> {
            recs.iter()
                .map(|r| match r {
                    WalRecord::Deposit { amount } => *amount,
                    _ => -1,
                })
                .collect()
        };
        let expect: Vec<i64> = (1..=N).collect();

        let mut w = WalWriter::open(&path, 1).unwrap();
        for i in 1..=N {
            w.append(&WalRecord::Deposit { amount: i });
            if i % 7 == 0 {
                // 促使组提交切批：刷盘线程与主线程的 flush 窗口交错
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        w.rotate("day").unwrap();

        // 归档：顺序 = 入队顺序（错序即丢失语义）
        let recs = read_all(&archived).unwrap();
        assert_eq!(amounts(&recs), expect, "归档内记录必须保序");

        // 停机路径同样保序
        let expect2: Vec<i64> = (1..=N).map(|i| 1000 + i).collect();
        for i in 1..=N {
            w.append(&WalRecord::Deposit { amount: 1000 + i });
            if i % 5 == 0 {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        w.stop().unwrap();
        let recs2 = read_all(&path).unwrap();
        assert_eq!(amounts(&recs2), expect2, "停机后文件必须保序");

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&archived);
    }
}
