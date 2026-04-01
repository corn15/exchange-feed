use anyhow::{Result, bail};
use chrono::{Datelike, TimeZone, Timelike};
use chrono_tz::America::New_York;
use time::OffsetDateTime;

use crate::config::{PolymarketSelectorMode, PolymarketStreamConfig};

pub fn resolve_slug(stream: &PolymarketStreamConfig, now: OffsetDateTime) -> Result<String> {
    match stream.mode {
        PolymarketSelectorMode::StaticSlug => stream
            .slug
            .as_ref()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| anyhow::anyhow!("missing static slug for {}", stream.instrument)),
        PolymarketSelectorMode::CryptoTimeBucket => resolve_crypto_time_bucket_slug(stream, now),
    }
}

pub fn next_rollover_at(
    stream: &PolymarketStreamConfig,
    now: OffsetDateTime,
    grace_sec: i64,
) -> Result<Option<OffsetDateTime>> {
    if grace_sec < 0 {
        bail!("selector grace must be >= 0");
    }
    match stream.mode {
        PolymarketSelectorMode::StaticSlug => Ok(None),
        PolymarketSelectorMode::CryptoTimeBucket => {
            let timeframe = stream
                .timeframe
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("missing timeframe for {}", stream.instrument))?;
            let rollover_epoch = current_bucket_end_epoch(timeframe, now)?;
            let check_epoch = rollover_epoch
                .checked_add(grace_sec)
                .ok_or_else(|| anyhow::anyhow!("rollover deadline overflow"))?;
            let check_at = OffsetDateTime::from_unix_timestamp(check_epoch)
                .map_err(|error| anyhow::anyhow!("invalid rollover deadline: {error}"))?;
            Ok(Some(check_at))
        }
    }
}

fn resolve_crypto_time_bucket_slug(
    stream: &PolymarketStreamConfig,
    now: OffsetDateTime,
) -> Result<String> {
    let timeframe = stream
        .timeframe
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("missing timeframe for {}", stream.instrument))?;
    let template = stream
        .slug_template
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("missing slug_template for {}", stream.instrument))?;

    let active_bucket_start_epoch = current_bucket_start_epoch(timeframe, now)?;
    let active_bucket_start = chrono::Utc
        .timestamp_opt(active_bucket_start_epoch, 0)
        .single()
        .ok_or_else(|| {
            anyhow::anyhow!("invalid active bucket start timestamp: {active_bucket_start_epoch}")
        })?;
    let active_bucket_start_et = active_bucket_start.with_timezone(&New_York);

    let hour_12 = match active_bucket_start_et.hour() % 12 {
        0 => 12,
        value => value,
    };
    let replacements = [
        ("{start_epoch}", active_bucket_start_epoch.to_string()),
        ("{year}", active_bucket_start_et.year().to_string()),
        (
            "{month}",
            active_bucket_start_et
                .format("%b")
                .to_string()
                .to_ascii_lowercase(),
        ),
        ("{day}", active_bucket_start_et.day().to_string()),
        ("{day2}", format!("{:02}", active_bucket_start_et.day())),
        ("{hour}", hour_12.to_string()),
        ("{hour2}", format!("{hour_12:02}")),
        ("{hour24}", active_bucket_start_et.hour().to_string()),
        (
            "{hour24_2}",
            format!("{:02}", active_bucket_start_et.hour()),
        ),
        ("{minute}", active_bucket_start_et.minute().to_string()),
        (
            "{minute2}",
            format!("{:02}", active_bucket_start_et.minute()),
        ),
        (
            "{ampm}",
            if active_bucket_start_et.hour() < 12 {
                "am".to_string()
            } else {
                "pm".to_string()
            },
        ),
    ];

    let mut slug = template.to_string();
    for (key, value) in replacements {
        slug = slug.replace(key, &value);
    }
    if slug.contains('{') || slug.contains('}') {
        bail!(
            "unsupported placeholder in slug_template for {}: {}",
            stream.instrument,
            template
        );
    }
    Ok(slug)
}

fn current_bucket_start_epoch(timeframe: &str, now: OffsetDateTime) -> Result<i64> {
    let bucket_seconds = parse_timeframe_seconds(timeframe)?;
    let now_epoch = now.unix_timestamp();
    let bucket_index = now_epoch.div_euclid(bucket_seconds);
    bucket_index
        .checked_mul(bucket_seconds)
        .ok_or_else(|| anyhow::anyhow!("active bucket timestamp overflow"))
}

fn current_bucket_end_epoch(timeframe: &str, now: OffsetDateTime) -> Result<i64> {
    let bucket_seconds = parse_timeframe_seconds(timeframe)?;
    current_bucket_start_epoch(timeframe, now)?
        .checked_add(bucket_seconds)
        .ok_or_else(|| anyhow::anyhow!("active bucket end timestamp overflow"))
}

fn parse_timeframe_seconds(raw: &str) -> Result<i64> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.len() < 2 {
        bail!("invalid polymarket timeframe: {raw}");
    }
    let (number, unit) = trimmed.split_at(trimmed.len() - 1);
    let value = number
        .parse::<i64>()
        .map_err(|err| anyhow::anyhow!("invalid polymarket timeframe {raw}: {err}"))?;
    if value <= 0 {
        bail!("timeframe must be positive: {raw}");
    }
    let seconds = match unit {
        "m" => value * 60,
        "h" => value * 60 * 60,
        "d" => value * 60 * 60 * 24,
        _ => bail!("unsupported polymarket timeframe unit in {raw}"),
    };
    Ok(seconds)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PolymarketStreamConfig;

    #[test]
    fn static_slug_returns_literal_slug() {
        let stream = PolymarketStreamConfig {
            instrument: "poly_manual".to_string(),
            mode: PolymarketSelectorMode::StaticSlug,
            timeframe: None,
            slug_template: None,
            slug: Some("bitboy-convicted".to_string()),
        };
        let slug = resolve_slug(
            &stream,
            OffsetDateTime::from_unix_timestamp(1_743_495_000).expect("time"),
        )
        .expect("resolve static slug");
        assert_eq!(slug, "bitboy-convicted");
    }

    #[test]
    fn static_slug_has_no_rollover_deadline() {
        let stream = PolymarketStreamConfig {
            instrument: "poly_manual".to_string(),
            mode: PolymarketSelectorMode::StaticSlug,
            timeframe: None,
            slug_template: None,
            slug: Some("bitboy-convicted".to_string()),
        };
        let now = OffsetDateTime::from_unix_timestamp(1_743_500_111).expect("time");
        let deadline = next_rollover_at(&stream, now, 1).expect("resolve deadline");
        assert!(deadline.is_none());
    }

    #[test]
    fn crypto_time_bucket_supports_start_epoch_template_for_active_bucket() {
        let stream = PolymarketStreamConfig {
            instrument: "poly_btc_15m".to_string(),
            mode: PolymarketSelectorMode::CryptoTimeBucket,
            timeframe: Some("15m".to_string()),
            slug_template: Some("btc-updown-15m-{start_epoch}".to_string()),
            slug: None,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_743_500_111).expect("time");
        let slug = resolve_slug(&stream, now).expect("resolve crypto bucket slug");
        assert_eq!(slug, "btc-updown-15m-1743499800");
    }

    #[test]
    fn crypto_time_bucket_rejects_end_epoch_placeholder() {
        let stream = PolymarketStreamConfig {
            instrument: "poly_btc_15m".to_string(),
            mode: PolymarketSelectorMode::CryptoTimeBucket,
            timeframe: Some("15m".to_string()),
            slug_template: Some("btc-updown-15m-{end_epoch}".to_string()),
            slug: None,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_743_500_111).expect("time");
        let error = resolve_slug(&stream, now).expect_err("end_epoch placeholder should fail");
        let details = format!("{error:#}");
        assert!(
            details.contains("unsupported placeholder"),
            "unexpected error details: {details}"
        );
    }

    #[test]
    fn crypto_time_bucket_supports_et_placeholders() {
        let stream = PolymarketStreamConfig {
            instrument: "poly_eth_1h".to_string(),
            mode: PolymarketSelectorMode::CryptoTimeBucket,
            timeframe: Some("1h".to_string()),
            slug_template: Some("ethereum-up-or-down-{month}-{day}-{hour}{ampm}-et".to_string()),
            slug: None,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_743_500_111).expect("time");
        let slug = resolve_slug(&stream, now).expect("resolve crypto bucket slug");
        assert_eq!(slug, "ethereum-up-or-down-apr-1-5am-et");
    }

    #[test]
    fn crypto_time_bucket_rollover_deadline_adds_grace_seconds() {
        let stream = PolymarketStreamConfig {
            instrument: "poly_btc_15m".to_string(),
            mode: PolymarketSelectorMode::CryptoTimeBucket,
            timeframe: Some("15m".to_string()),
            slug_template: Some("btc-updown-15m-{start_epoch}".to_string()),
            slug: None,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_743_500_111).expect("time");
        let deadline = next_rollover_at(&stream, now, 1)
            .expect("resolve deadline")
            .expect("deadline exists");
        assert_eq!(deadline.unix_timestamp(), 1_743_500_701);
    }
}
