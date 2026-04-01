use anyhow::{Result, bail};

use crate::model::{BinaryComplementaryMetadata, InstrumentMetadata, InstrumentMetadataKind};

use super::types::{
    GammaMarketResponse, POLYMARKET_MARKET_MODEL, POLYMARKET_TICK_SIZE, ResolvedMarket,
};

#[derive(Debug, Clone)]
pub enum MetadataTransition {
    Unchanged,
    UpdateOnly(InstrumentMetadata),
    Rebind(InstrumentMetadata),
}

pub fn resolve_market(market: GammaMarketResponse) -> Result<ResolvedMarket> {
    if market.outcomes.len() != 2 || market.clob_token_ids.len() != 2 {
        bail!(
            "unsupported polymarket market shape for slug={}: expected 2 outcomes and 2 tokens",
            market.slug
        );
    }

    let normalized = market
        .outcomes
        .iter()
        .enumerate()
        .map(|(index, outcome)| (index, outcome.trim().to_ascii_lowercase()))
        .collect::<Vec<_>>();

    let Some((canonical_index, canonical_outcome)) =
        normalized.iter().find_map(|(index, outcome)| {
            if outcome == "yes" || outcome == "up" {
                Some((*index, outcome.clone()))
            } else {
                None
            }
        })
    else {
        bail!(
            "unsupported polymarket outcomes for slug={}: {:?}",
            market.slug,
            market.outcomes
        );
    };

    let complement_index = if canonical_index == 0 { 1 } else { 0 };
    let complement_outcome = normalized[complement_index].1.as_str();
    if complement_outcome != "no" && complement_outcome != "down" {
        bail!(
            "unsupported complement outcome for slug={}: {:?}",
            market.slug,
            market.outcomes
        );
    }

    let end_ts_ms = parse_market_end_ts_ms(&market)?;
    Ok(ResolvedMarket {
        slug: market.slug,
        condition_id: market.condition_id,
        canonical_outcome,
        canonical_token_id: market.clob_token_ids[canonical_index].clone(),
        complement_token_id: market.clob_token_ids[complement_index].clone(),
        min_order_size: market.order_min_size,
        end_ts_ms,
    })
}

pub fn build_metadata(
    source: &str,
    instrument: &str,
    version: u64,
    ts_recv_ms: i64,
    market: &ResolvedMarket,
) -> InstrumentMetadata {
    InstrumentMetadata {
        source: source.to_string(),
        instrument: instrument.to_string(),
        version,
        ts_recv_ms,
        kind: InstrumentMetadataKind::BinaryComplementary(BinaryComplementaryMetadata {
            slug: market.slug.clone(),
            condition_id: market.condition_id.clone(),
            canonical_outcome: market.canonical_outcome.clone(),
            canonical_token_id: market.canonical_token_id.clone(),
            complement_token_id: market.complement_token_id.clone(),
            tick_size: POLYMARKET_TICK_SIZE,
            min_order_size: market.min_order_size,
            end_ts_ms: market.end_ts_ms,
            market_model: POLYMARKET_MARKET_MODEL.to_string(),
        }),
    }
}

pub fn classify_transition(
    current: Option<&InstrumentMetadata>,
    source: &str,
    instrument: &str,
    version: u64,
    ts_recv_ms: i64,
    market: &ResolvedMarket,
) -> Result<MetadataTransition> {
    let next = build_metadata(source, instrument, version, ts_recv_ms, market);
    let Some(current) = current else {
        return Ok(MetadataTransition::Rebind(next));
    };

    let current_kind = match &current.kind {
        InstrumentMetadataKind::BinaryComplementary(value) => value,
        InstrumentMetadataKind::Spot(_) => bail!("unexpected spot metadata for polymarket stream"),
    };
    let next_kind = match &next.kind {
        InstrumentMetadataKind::BinaryComplementary(value) => value,
        InstrumentMetadataKind::Spot(_) => bail!("unexpected spot metadata transition"),
    };

    if same_binding(current_kind, next_kind) {
        if current_kind.min_order_size == next_kind.min_order_size
            && current_kind.end_ts_ms == next_kind.end_ts_ms
        {
            Ok(MetadataTransition::Unchanged)
        } else {
            Ok(MetadataTransition::UpdateOnly(next))
        }
    } else {
        Ok(MetadataTransition::Rebind(next))
    }
}

fn same_binding(current: &BinaryComplementaryMetadata, next: &BinaryComplementaryMetadata) -> bool {
    current.slug == next.slug
        && current.condition_id == next.condition_id
        && current.canonical_outcome == next.canonical_outcome
        && current.canonical_token_id == next.canonical_token_id
        && current.complement_token_id == next.complement_token_id
        && current.market_model == next.market_model
}

fn parse_market_end_ts_ms(market: &GammaMarketResponse) -> Result<i64> {
    let raw = market
        .end_date_iso
        .as_deref()
        .or(market.end_date.as_deref())
        .ok_or_else(|| anyhow::anyhow!("missing market end date for slug={}", market.slug))?;

    const RFC3339_WITHOUT_OFFSET: &[time::format_description::FormatItem<'static>] =
        time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]");
    const DATE_ONLY: &[time::format_description::FormatItem<'static>] =
        time::macros::format_description!("[year]-[month]-[day]");

    if let Ok(value) =
        time::OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
    {
        return Ok(value.unix_timestamp_nanos() as i64 / 1_000_000);
    }
    if let Ok(value) = time::PrimitiveDateTime::parse(raw, RFC3339_WITHOUT_OFFSET) {
        return Ok(value.assume_utc().unix_timestamp_nanos() as i64 / 1_000_000);
    }
    if let Ok(value) = time::Date::parse(raw, DATE_ONLY) {
        return Ok(value.midnight().assume_utc().unix_timestamp_nanos() as i64 / 1_000_000);
    }

    bail!(
        "unsupported market end date format for slug={}: {raw}",
        market.slug
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_market() -> GammaMarketResponse {
        serde_json::from_str(
            r#"{
                "slug": "bitboy-convicted",
                "conditionId": "0xabc",
                "outcomes": "[\"Yes\", \"No\"]",
                "clobTokenIds": "[\"1\", \"2\"]",
                "orderMinSize": 5,
                "endDateIso": "2026-03-31"
            }"#,
        )
        .expect("decode sample market")
    }

    #[test]
    fn resolve_market_picks_yes_token_as_canonical() {
        let resolved = resolve_market(sample_market()).expect("resolve market");
        assert_eq!(resolved.canonical_outcome, "yes");
        assert_eq!(resolved.canonical_token_id, "1");
        assert_eq!(resolved.complement_token_id, "2");
        assert_eq!(resolved.min_order_size, 5.0);
    }

    #[test]
    fn min_order_size_change_is_metadata_update_without_rebind() {
        let resolved = resolve_market(sample_market()).expect("resolve market");
        let current = build_metadata("polymarket", "poly_btc_15m", 1, 1000, &resolved);

        let mut updated = resolved.clone();
        updated.min_order_size = 10.0;
        match classify_transition(
            Some(&current),
            "polymarket",
            "poly_btc_15m",
            2,
            2000,
            &updated,
        )
        .expect("classify transition")
        {
            MetadataTransition::UpdateOnly(value) => assert_eq!(value.version, 2),
            other => panic!("unexpected transition: {other:?}"),
        }
    }
}
