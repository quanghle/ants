//! Owner key takeout. Only confirm after verifying and durably storing the decrypted keys.
use super::*;

#[derive(Debug, Deserialize)]
pub struct ExportSession {
    pub export_id: String,
    pub user_code: String,
    pub verification_url: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct ExportBundle {
    pub sealed_bundle: String,
    pub confirm_challenge: String,
}

pub fn begin_export(bus_pub: &str, recipient_xkey: &str) -> HttpRequest<ExportSession> {
    post(format!("{}/export/begin", colony(bus_pub)), json!({"recipient_xkey":recipient_xkey}))
}

pub fn fetch_export(bus_pub: &str, export_id: &str) -> HttpRequest<ExportBundle> {
    post(format!("{}/export/fetch", colony(bus_pub)), json!({"export_id":export_id}))
}

pub fn confirm_export(bus_pub: &str, export_id: &str, signature: &[u8]) -> HttpRequest<()> {
    post(
        format!("{}/export/confirm", colony(bus_pub)),
        json!({"export_id":export_id,"proof_signature":BASE64URL_NOPAD.encode(signature)}),
    )
}
