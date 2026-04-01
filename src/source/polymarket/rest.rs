use anyhow::{Context, Result};
use reqwest::Client;
use serde::Serialize;

use super::types::{BookSummary, GammaMarketResponse};

#[derive(Debug, Clone)]
pub struct PolymarketRestClient {
    client: Client,
    gamma_base_url: String,
    clob_base_url: String,
}

impl PolymarketRestClient {
    pub fn new(client: Client, gamma_base_url: String, clob_base_url: String) -> Self {
        Self {
            client,
            gamma_base_url,
            clob_base_url,
        }
    }

    pub async fn fetch_market_by_slug(&self, slug: &str) -> Result<GammaMarketResponse> {
        let url = format!(
            "{}/markets/slug/{slug}",
            self.gamma_base_url.trim_end_matches('/')
        );
        let response = self
            .client
            .get(url)
            .send()
            .await
            .with_context(|| format!("request polymarket market failed for slug={slug}"))?;
        let response = response
            .error_for_status()
            .with_context(|| format!("polymarket market returned error for slug={slug}"))?;
        response
            .json::<GammaMarketResponse>()
            .await
            .with_context(|| format!("parse polymarket market response failed for slug={slug}"))
    }

    pub async fn fetch_books(&self, token_ids: &[String]) -> Result<Vec<BookSummary>> {
        let url = format!("{}/books", self.clob_base_url.trim_end_matches('/'));
        let body = token_ids
            .iter()
            .map(|token_id| BookRequest { token_id })
            .collect::<Vec<_>>();
        let response = self
            .client
            .post(url)
            .json(&body)
            .send()
            .await
            .context("request polymarket books failed")?;
        let response = response
            .error_for_status()
            .context("polymarket books returned error status")?;
        response
            .json::<Vec<BookSummary>>()
            .await
            .context("parse polymarket books response failed")
    }
}

#[derive(Debug, Serialize)]
struct BookRequest<'a> {
    token_id: &'a str,
}
