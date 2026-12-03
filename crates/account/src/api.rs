use std::time::{Duration, SystemTime};

use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::redirect::Policy;
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, from_slice, from_value};
use tokio::time::sleep;

use crate::Error;

pub const API_URL: &str = "https://drive-api.proton.me/";
/// The app identifier sent to Proton in the `x-pm-appversion` header.
///
/// Proton refuses requests from clients it cannot identify.
///
/// Proton splits the identifier on dashes into sections, so the app name must not contain one.
/// `external-drive-cloud-chamber` is refused with code 2064 ("Invalid section name").
pub const APP_VERSION: &str = concat!("external-drive-cloudchamber@", env!("CARGO_PKG_VERSION"));

const RETRIES: u32 = 3;

pub fn http_client() -> Result<Client, Error> {
    Client::builder()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .build()
        .map_err(|error| Error::Network(error.without_url()))
}

pub fn add_app_version(headers: &mut HeaderMap) {
    headers.insert("x-pm-appversion", HeaderValue::from_static(APP_VERSION));
}

pub fn retry_delay(headers: &HeaderMap, attempt: u32) -> Duration {
    let backoff = Duration::from_secs(1_u64 << attempt.min(6));
    let retry_after = headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    httpdate::parse_http_date(value)
                        .ok()
                        .map(|date| date.duration_since(SystemTime::now()).unwrap_or_default())
                })
        })
        .unwrap_or_default();
    backoff.max(retry_after)
}

#[derive(Clone)]
pub(crate) struct Api {
    pub client: Client,
    pub base: Url,
}

impl Api {
    pub fn proton(client: Client) -> Self {
        Self {
            client,
            base: Self::proton_url(),
        }
    }

    pub fn proton_url() -> Url {
        Url::parse(API_URL).expect("the Proton API URL is valid")
    }

    pub fn url(&self, path: &str) -> Url {
        self.base.join(path).expect("the Proton API path is valid")
    }

    pub async fn send(&self, request: RequestBuilder) -> Result<Response, Error> {
        let mut headers = HeaderMap::new();
        add_app_version(&mut headers);
        let request = request.headers(headers);
        for attempt in 0..RETRIES {
            let Some(retry) = request.try_clone() else {
                break;
            };
            match retry.send().await {
                Ok(response)
                    if matches!(
                        response.status(),
                        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
                    ) =>
                {
                    sleep(retry_delay(response.headers(), attempt)).await;
                }
                Ok(response) => return Ok(response),
                Err(error) if error.is_connect() => {
                    sleep(retry_delay(&HeaderMap::new(), attempt)).await;
                }
                Err(error) => return Err(Error::Network(error.without_url())),
            }
        }
        request
            .send()
            .await
            .map_err(|error| Error::Network(error.without_url()))
    }
}

#[derive(Deserialize)]
struct ApiCode {
    #[serde(rename = "Code")]
    code: u32,
    #[serde(rename = "Error")]
    message: Option<String>,
}

pub(crate) async fn decode<T: DeserializeOwned>(response: Response) -> Result<T, Error> {
    let status = response.status();
    let bytes = response
        .bytes()
        .await
        .map_err(|error| Error::Network(error.without_url()))?;
    let value: Value = match from_slice(&bytes) {
        Ok(value) => value,
        Err(_) if !status.is_success() => {
            return Err(Error::Rejected {
                status,
                code: 0,
                message: None,
            });
        }
        Err(error) => return Err(Error::AccountResponse(error)),
    };
    let (code, message) =
        from_value::<ApiCode>(value.clone()).map_or((0, None), |value| (value.code, value.message));
    match code {
        9001 => Err(Error::HumanVerification),
        1000 | 1001 if status.is_success() => from_value(value).map_err(Error::AccountResponse),
        _ => Err(Error::Rejected {
            status,
            code,
            message,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lets_expect::lets_expect;
    use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};

    use super::{APP_VERSION, retry_delay};

    fn headers(retry_after: Option<&'static str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(value) = retry_after {
            headers.insert(RETRY_AFTER, HeaderValue::from_static(value));
        }
        headers
    }

    fn seconds(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    /// Whether `identifier` has the form Proton accepts: `<platform>-<product>-<app>@<version>`.
    fn proton_accepts(identifier: &str) -> bool {
        let Some((name, version)) = identifier.split_once('@') else {
            return false;
        };
        let sections: Vec<&str> = name.split('-').collect();
        let version_parts: Vec<&str> = version.split('.').collect();
        matches!(sections.as_slice(), ["external", "drive", app] if !app.is_empty())
            && version_parts.len() == 3
            && version_parts
                .iter()
                .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit()))
    }

    lets_expect! {
        expect(proton_accepts(identifier)) as an_app_identifier {
            let identifier = APP_VERSION;

            to be_true

            when(identifier = "external-drive-cloud-chamber@0.1.0") as the_app_name_has_a_dash to be_false
            when(identifier = "external-drive-cloudchamber") as the_version_is_missing to be_false
            when(identifier = "external-drive-cloudchamber@0.1") as the_version_is_short to be_false
            when(identifier = "external-drive-cloudchamber@0.1.0-dev") as the_version_has_a_suffix to be_false
            when(identifier = "external-drive-@0.1.0") as the_app_name_is_empty to be_false
            when(identifier = "web-drive-cloudchamber@0.1.0") as the_platform_is_wrong to be_false
        }

        expect(retry_delay(&headers(retry_after), attempt)) as the_delay_before_a_retry {
            let retry_after = None;
            let attempt = 0;

            to equal(seconds(1))

            when(attempt = 2) as two_retries_have_been_made to equal(seconds(4))
            when(attempt = 100) as many_retries_have_been_made to equal(seconds(64))

            when(retry_after = Some("25")) as proton_asks_for_a_longer_wait {
                to equal(seconds(25))

                when(attempt = 5) as the_backoff_is_longer_still to equal(seconds(32))
            }

            when(retry_after = Some("Thu, 01 Jan 1970 00:00:00 GMT"), attempt = 1) as the_date_has_passed {
                to equal(seconds(2))
            }

            when(retry_after = Some("invalid"), attempt = 2) as the_header_is_unreadable {
                to equal(seconds(4))
            }
        }
    }
}
