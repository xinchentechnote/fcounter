//! UTC 纳秒 ↔ 深市时间格式（YYYYMMDDHHMMSSsss，i64 数值，毫秒精度）转换。
//!
//! 算法：Howard Hinnant 的 civil_from_days / days_from_civil（无外部依赖）。

/// 纳秒时间戳 → YYYYMMDDHHMMSSsss 数值（毫秒截断）。
pub fn ns_to_szse(ts: i64) -> i64 {
    let ms = ts.div_euclid(1_000_000);
    let secs = ms.div_euclid(1000);
    let ms_part = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let (hh, mm, ss) = (sod / 3600, (sod % 3600) / 60, sod % 60);
    y as i64 * 10_000_000_000_000  // YYYY × 10^13
        + m as i64 * 100_000_000_000  // MM × 10^11
        + d as i64 * 1_000_000_000   // DD × 10^9
        + hh * 10_000_000            // hh × 10^7
        + mm * 100_000               // mm × 10^5
        + ss * 1_000                 // ss × 10^3
        + ms_part // sss
}

/// YYYYMMDDHHMMSSsss 数值 → 纳秒时间戳（按 UTC 解释；交易所时区语义由调用方处理）。
pub fn szse_to_ns(v: i64) -> i64 {
    let ms_part = v % 1_000; // sss
    let ss = (v / 1_000) % 100; // ss
    let mm = (v / 100_000) % 100; // mm
    let hh = (v / 10_000_000) % 100; // hh
    let d = (v / 1_000_000_000) % 100; // DD
    let m = (v / 100_000_000_000) % 100; // MM
    let y = v / 10_000_000_000_000; // YYYY
    let days = days_from_civil(y, m, d);
    let total_ms = (days * 86_400 + hh * 3600 + mm * 60 + ss) * 1_000 + ms_part;
    total_ms * 1_000_000
}

/// 天数（自 1970-01-01）→ 公历年月日（Hinnant civil_from_days）。
pub fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    ((y + i64::from(m <= 2)) as i32, m, d)
}

/// 公历年月日 → 天数（Hinnant days_from_civil）。
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64; // [0, 399]
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_instants() {
        // 2026-09-29T08:30:00.123Z → 20260929083000123
        let days = days_from_civil(2026, 9, 29);
        let total_ms = (days * 86_400 + 8 * 3600 + 30 * 60) * 1_000 + 123;
        let ns = total_ms * 1_000_000;
        assert_eq!(ns_to_szse(ns), 20_260_929_083_000_123); // 20260929083000123
        assert_eq!(szse_to_ns(20_260_929_083_000_123), ns);
    }

    #[test]
    fn epoch_and_leap() {
        assert_eq!(ns_to_szse(0), 19700101000000000i64); // 1970-01-01 00:00:00.000
        assert_eq!(
            days_from_civil(2000, 3, 1) - days_from_civil(2000, 2, 28),
            2
        );
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        let (y, m, d) = civil_from_days(0);
        assert_eq!((y, m, d), (1970, 1, 1));
    }

    #[test]
    fn roundtrip_random() {
        // 固定种子简单 LCG，往返一致（毫秒精度内）
        let mut x = 42u64;
        for _ in 0..1000 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let ns = (x >> 4) as i64 % (50 * 365 * 86_400 * 1_000_000_000);
            let sz = ns_to_szse(ns);
            let back = szse_to_ns(sz);
            assert_eq!(back / 1_000_000, ns / 1_000_000, "ms 精度往返 ns={ns}");
        }
    }
}
