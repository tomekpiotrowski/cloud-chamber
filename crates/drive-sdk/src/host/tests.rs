use std::future::ready;
use std::time::{Duration, Instant};

use account::{
    API_URL, APP_VERSION, Address, AddressKey, Addresses, Error as AccountError, Session,
    SessionManager, http_client,
};
use bytes::Bytes;
use lets_expect::lets_expect;
use prost::{Message, Name};
use prost_types::Any;
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::{Method, Url};
use serde_json::{from_value, json};
use tokio::runtime::Handle;
use tokio::sync::oneshot::Receiver;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::{
    Host, MAX_REQUEST_BODY, PreparedRequest, Registration, cancel_http, dispose_http,
    is_proton_url, read_body, read_http, request_account, request_http,
};
use crate::Error;
use crate::bridge::ByteArray;
use crate::bridge::replies::expect_reply;
use crate::proto::account_request::Payload as AccountRequestKind;
use crate::proto::response::Result as ResponseResult;
use crate::proto::{
    AccountRequest, Address as SdkAddress, ErrorDomain, GetAddressPrimaryPrivateKeyRequest,
    GetAddressPrivateKeysRequest, GetAddressPublicKeysRequest, GetAddressRequest,
    GetDefaultAddressRequest, HttpHeader, HttpRequest, HttpRequestType, HttpResponse,
    RepeatedBytesValue, Response,
};

fn session() -> Session {
    from_value(json!({
        "uid": "uid",
        "access_token": "access",
        "refresh_token": "refresh",
        "key_password": [1],
        "cache_key": vec![2; 32],
    }))
    .unwrap()
}

/// A host which treats `api` as Proton's account and Drive server.
fn host(api: &MockServer) -> Host {
    let api = Url::parse(&api.uri()).unwrap();
    let client = http_client().unwrap();
    Host {
        runtime: Handle::current(),
        session: SessionManager::with_base_url(client.clone(), api.clone(), session(), None),
        api,
        client,
        addresses: Addresses::new(Vec::new()),
        expired: CancellationToken::new(),
    }
}

fn get(server: &MockServer) -> PreparedRequest {
    PreparedRequest {
        url: Url::parse(&server.uri()).unwrap().join("data").unwrap(),
        method: Method::GET,
        headers: HeaderMap::new(),
        body: None,
    }
}

fn status(reply: Result<Any, Error>) -> Result<i32, Error> {
    let response: HttpResponse = reply?.to_msg().unwrap();
    Ok(response.status_code.unwrap())
}

/// Answer requests made with this access token.
async fn answer(server: &MockServer, token: &str, response: ResponseTemplate) {
    Mock::given(path("/data"))
        .and(header("authorization", format!("Bearer {token}").as_str()))
        .and(header("x-pm-uid", "uid"))
        .respond_with(response)
        .mount(server)
        .await;
}

async fn refresh(server: &MockServer, response: ResponseTemplate) {
    Mock::given(method("POST"))
        .and(path("/auth/v4/refresh"))
        .respond_with(response)
        .mount(server)
        .await;
}

fn answered(status: u16) -> ResponseTemplate {
    ResponseTemplate::new(status)
}

fn rotated() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(json!({"Code": 1000, "AccessToken": "rotated", "RefreshToken": "next"}))
}

fn rejected() -> ResponseTemplate {
    ResponseTemplate::new(422).set_body_json(json!({"Code": 10013}))
}

/// The access tokens a server received requests with, in order.
async fn tokens_received(server: &MockServer) -> Vec<String> {
    let requests = server.received_requests().await.unwrap();
    requests
        .iter()
        .filter(|request| request.url.path() == "/data")
        .map(|request| {
            let value = request.headers.get("authorization").unwrap();
            value.to_str().unwrap().replace("Bearer ", "")
        })
        .collect()
}

fn tokens(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// What sending one request led to.
struct Exchange {
    result: Result<i32, Error>,
    tokens: Vec<String>,
    refreshes: usize,
    expired: bool,
}

/// Send a request to Proton's server, or to block storage, which answers the
/// current and the refreshed token as given.
async fn exchange(
    to_storage: bool,
    first: u16,
    second: u16,
    renewal: ResponseTemplate,
) -> Exchange {
    let api = MockServer::start().await;
    let storage = MockServer::start().await;
    let target = if to_storage { &storage } else { &api };
    answer(target, "access", answered(first)).await;
    answer(target, "rotated", answered(second)).await;
    refresh(&api, renewal).await;
    let host = host(&api);
    let result = status(host.send(get(target)).await);
    let refreshes = api
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/auth/v4/refresh")
        .count();
    Exchange {
        result,
        tokens: tokens_received(target).await,
        refreshes,
        expired: host.expired.is_cancelled(),
    }
}

/// The status after a server asked for a wait once, and how long it took.
async fn after_being_asked_to_wait() -> (Option<i32>, bool) {
    let api = MockServer::start().await;
    let busy = answered(429).insert_header("Retry-After", "2");
    Mock::given(path("/data"))
        .respond_with(busy)
        .up_to_n_times(1)
        .mount(&api)
        .await;
    answer(&api, "access", answered(200)).await;
    let started = Instant::now();
    let result = status(host(&api).send(get(&api)).await);
    (result.ok(), started.elapsed() >= Duration::from_secs(2))
}

/// The status from a server which stays unavailable, and the attempts made.
async fn from_an_unavailable_server() -> (Option<i32>, usize) {
    let api = MockServer::start().await;
    answer(&api, "access", answered(503)).await;
    let result = status(host(&api).send(get(&api)).await);
    (result.ok(), tokens_received(&api).await.len())
}

fn prepared(url: &str, method: &str, kind: HttpRequestType) -> HttpRequest {
    HttpRequest {
        r#type: Some(kind.into()),
        url: Some(url.into()),
        method: Some(method.into()),
        headers: ["Authorization", "x-pm-uid", "x-pm-appversion", "x-kept"]
            .into_iter()
            .map(|name| HttpHeader {
                name: Some(name.into()),
                values: vec!["from-library".into()],
            })
            .collect(),
        ..HttpRequest::default()
    }
}

const DRIVE: &str = "https://drive-api.proton.me/drive/shares";

fn proton() -> Url {
    Url::parse(API_URL).unwrap()
}

/// What would be sent for a request from the library.
#[derive(Debug)]
struct Prepared {
    carries_the_librarys_session: bool,
    app_version: Option<HeaderValue>,
    kept: Option<HeaderValue>,
    has_body: bool,
}

async fn prepare(url: &str, method: &str, kind: HttpRequestType) -> Result<Prepared, Error> {
    let request = PreparedRequest::new(prepared(url, method, kind), &proton()).await?;
    Ok(Prepared {
        carries_the_librarys_session: request.headers.contains_key("authorization")
            || request.headers.contains_key("x-pm-uid"),
        app_version: request.headers.get("x-pm-appversion").cloned(),
        kept: request.headers.get("x-kept").cloned(),
        has_body: request.body.is_some(),
    })
}

fn header_value(value: &'static str) -> Option<HeaderValue> {
    Some(HeaderValue::from_static(value))
}

fn address() -> Address {
    let key = |id: &str, byte: u8, allow_verification: bool| AddressKey {
        id: id.into(),
        active: true,
        allow_encryption: true,
        allow_verification,
        private_key: vec![byte].into(),
        public_key: vec![byte + 100],
    };
    Address {
        id: "address".into(),
        email: "Me@proton.me".into(),
        order: 1,
        status: 1,
        primary_key_index: 1,
        keys: vec![key("old", 1, false), key("primary", 2, true)],
    }
}

fn request(payload: AccountRequestKind) -> AccountRequest {
    AccountRequest {
        payload: Some(payload),
    }
}

/// Answer the library from an account with one address.
async fn ask_through(api: &MockServer, payload: AccountRequestKind) -> Result<Any, Error> {
    let mut host = host(api);
    host.addresses = Addresses::new(vec![address()]);
    host.account_response(request(payload)).await
}

async fn ask(payload: AccountRequestKind) -> Result<Any, Error> {
    ask_through(&MockServer::start().await, payload).await
}

async fn reply_to<T: Name + Default>(payload: AccountRequestKind) -> T {
    ask(payload).await.unwrap().to_msg().unwrap()
}

async fn empty_account_request() -> Result<Any, Error> {
    let api = MockServer::start().await;
    host(&api)
        .account_response(AccountRequest { payload: None })
        .await
}

fn default_address() -> AccountRequestKind {
    AccountRequestKind::GetDefaultAddress(GetDefaultAddressRequest {})
}

fn by_id(id: &str) -> AccountRequestKind {
    AccountRequestKind::GetAddress(GetAddressRequest {
        address_id: Some(id.into()),
    })
}

fn primary_private_key() -> AccountRequestKind {
    AccountRequestKind::GetAddressPrimaryPrivateKey(GetAddressPrimaryPrivateKeyRequest {
        address_id: Some("address".into()),
    })
}

fn private_keys() -> AccountRequestKind {
    AccountRequestKind::GetAddressPrivateKeys(GetAddressPrivateKeysRequest {
        address_id: Some("address".into()),
    })
}

fn public_keys(email: &str) -> AccountRequestKind {
    AccountRequestKind::GetAddressPublicKeys(GetAddressPublicKeysRequest {
        email_address: Some(email.into()),
    })
}

async fn key_lookup(server: &MockServer, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path("/core/v4/keys/all"))
        .respond_with(response)
        .mount(server)
        .await;
}

/// Proton's answer for an address without keys.
fn nobody() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"Code": 1000, "Address": {"Keys": []}}))
}

/// The public keys handed out for an address, and the lookups that took.
async fn public_keys_for(email: &str) -> (Vec<Vec<u8>>, usize) {
    let api = MockServer::start().await;
    key_lookup(&api, nobody()).await;
    let reply: RepeatedBytesValue = ask_through(&api, public_keys(email))
        .await
        .unwrap()
        .to_msg()
        .unwrap();
    (reply.value, api.received_requests().await.unwrap().len())
}

/// What the library was told after asking about an account.
struct Callback {
    response: Response,
    expired: bool,
}

impl Callback {
    fn failure(&self) -> Option<ErrorDomain> {
        failure(&self.response)
    }

    fn public_key_count(&self) -> usize {
        let keys: RepeatedBytesValue = value(&self.response);
        keys.value.len()
    }
}

/// Ask about another person's keys the way the library does.
async fn account_callback(known_host: bool, bytes: Vec<u8>, lookup: ResponseTemplate) -> Callback {
    let api = MockServer::start().await;
    key_lookup(&api, lookup).await;
    refresh(&api, rejected()).await;
    let registration = Registration::of(host(&api)).unwrap();
    let handle = if known_host { registration.handle } else { 0 };
    let (reply, response) = expect_reply();
    request_account(handle, bytes.as_slice().into(), reply);
    Callback {
        response: response.await.unwrap(),
        expired: registration.expired.is_cancelled(),
    }
}

fn lookup_request() -> Vec<u8> {
    request(public_keys("someone@proton.me")).encode_to_vec()
}

fn incoming(url: &str) -> Vec<u8> {
    prepared(url, "GET", HttpRequestType::RegularApi).encode_to_vec()
}

/// Hand a request to the program the way the library does.
fn begin(host: isize, request: &[u8]) -> (isize, Receiver<Response>) {
    let (reply, response) = expect_reply();
    (request_http(host, request.into(), reply), response)
}

/// Whether a request was started, and the failure reported for it.
async fn refused(known_host: bool, bytes: Vec<u8>) -> (bool, Option<ErrorDomain>) {
    let api = MockServer::start().await;
    let registration = Registration::of(host(&api)).unwrap();
    let handle = if known_host { registration.handle } else { 0 };
    let (operation, response) = begin(handle, &bytes);
    (operation != 0, failure(&response.await.unwrap()))
}

fn value<T: Name + Default>(response: &Response) -> T {
    match &response.result {
        Some(ResponseResult::Value(value)) => value.to_msg().unwrap(),
        other => panic!("expected a value, not {other:?}"),
    }
}

/// The kind of failure the library was told about.
fn failure(response: &Response) -> Option<ErrorDomain> {
    match &response.result {
        Some(ResponseResult::Error(error)) => Some(error.domain()),
        _ => None,
    }
}

/// Cancel a request the server is slow to answer, and report what the library
/// hears.
async fn cancelled_request() -> Option<ErrorDomain> {
    let api = MockServer::start().await;
    let slow = answered(200).set_delay(Duration::from_secs(30));
    Mock::given(path("/data"))
        .respond_with(slow)
        .mount(&api)
        .await;
    let registration = Registration::of(host(&api)).unwrap();
    let url = format!("{}/data", api.uri());
    let (operation, response) = begin(registration.handle, &incoming(&url));
    cancel_http(operation);
    let response = timeout(Duration::from_secs(5), response).await;
    failure(&response.unwrap().unwrap())
}

/// Read once from a response, the way the library does.
async fn read(stream: isize, size: usize) -> (Response, Vec<u8>) {
    let mut buffer = vec![0_u8; size];
    let (reply, response) = expect_reply();
    let target = ByteArray {
        pointer: buffer.as_mut_ptr(),
        length: buffer.len(),
    };
    read_http(stream, target, reply);
    let response = response.await.unwrap();
    let count = match &response.result {
        Some(ResponseResult::Value(value)) => value.to_msg::<i32>().unwrap() as usize,
        _ => 0,
    };
    buffer.truncate(count);
    (response, buffer)
}

/// Read a response to its end, in pieces no larger than `size`.
async fn read_all(stream: isize, size: usize) -> Vec<u8> {
    let mut contents = Vec::new();
    loop {
        let (_, piece) = read(stream, size).await;
        if piece.is_empty() {
            return contents;
        }
        contents.extend(piece);
    }
}

async fn body_of(pieces: Vec<Result<Vec<u8>, Error>>) -> Result<Bytes, Error> {
    let mut pieces = pieces.into_iter();
    read_body(|| ready(pieces.next().unwrap())).await
}

lets_expect! { #tokio_test
    expect(exchange(to_storage, first, second, renewal).await) as sending_a_request {
        let to_storage = false;
        let first = 200;
        let second = 200;
        let renewal = rotated();

        to carry_the_session {
            have(result) match_pattern!(Ok(200)),
            have(tokens) equal(tokens(&["access"])),
            have(refreshes) equal(0)
        }

        when(first = 401) as the_session_is_rejected {
            to refresh_it_and_retry {
                have(result) match_pattern!(Ok(200)),
                have(tokens) equal(tokens(&["access", "rotated"])),
                have(refreshes) equal(1)
            }

            when(second = 401) as the_new_session_is_rejected_too {
                to retry_only_once {
                    have(result) match_pattern!(Ok(401)),
                    have(tokens) equal(tokens(&["access", "rotated"])),
                    have(refreshes) equal(1)
                }
            }

            when the_refresh_is_rejected {
                let renewal = rejected();

                to report_an_expired_session {
                    have(result) match_pattern!(Err(Error::Account(AccountError::SessionExpired))),
                    have(expired) be_true
                }
            }
        }

        when(to_storage = true) as it_goes_to_block_storage {
            to carry_the_session {
                have(result) match_pattern!(Ok(200)),
                have(tokens) equal(tokens(&["access"]))
            }

            when(first = 401) as the_session_is_rejected {
                to refresh_it_and_retry {
                    have(result) match_pattern!(Ok(200)),
                    have(tokens) equal(tokens(&["access", "rotated"])),
                    have(refreshes) equal(1)
                }
            }
        }
    }

    expect(after_being_asked_to_wait().await) as a_busy_server {
        to be_waited_for_as_long_as_it_asks { equal((Some(200), true)) }
    }

    expect(from_an_unavailable_server().await) as an_unavailable_server {
        to be_given_up_on_after_three_retries { equal((Some(503), 4)) }
    }

    expect(prepare(DRIVE, "GET", HttpRequestType::RegularApi).await.unwrap()) as a_prepared_request {
        to keep_only_headers_which_do_not_belong_to_this_program {
            have(carries_the_librarys_session) be_false,
            have(app_version.clone()) equal(header_value(APP_VERSION)),
            have(kept.clone()) equal(header_value("from-library")),
            have(has_body) be_false
        }
    }

    expect(prepare(url, verb, kind).await.is_ok()) as whether_a_request_is_sent {
        let url = DRIVE;
        let verb = "GET";
        let kind = HttpRequestType::RegularApi;

        to be_true

        when(verb = "HEAD") as it_asks_for_headers to be_true
        when(verb = "POST") as it_posts to be_true
        when(verb = "PUT") as it_puts to be_false
        when(verb = "DELETE") as it_deletes to be_false
        when(verb = "PATCH") as it_patches to be_false
        when(verb = "") as it_has_no_method to be_false

        when it_uploads_a_block {
            let verb = "POST";
            let kind = HttpRequestType::StorageUpload;

            to be_false
        }

        when it_uploads_a_small_file {
            let verb = "POST";
            let kind = HttpRequestType::SmallUpload;

            to be_false
        }
    }

    expect(prepare("https://example.com/blocks", "GET", HttpRequestType::StorageDownload).await.unwrap_err().to_string()) as the_refusal_of_a_foreign_server {
        to name_it { equal("the Proton library asked for an address outside Proton: example.com".to_owned()) }
    }

    expect(is_proton_url(&Url::parse(url).unwrap())) as whether_an_address_belongs_to_proton {
        when(url = "https://drive-api.proton.me/") as it_is_the_drive_server to be_true
        when(url = "https://fra-storage.proton.me:443/blocks") as it_is_block_storage to be_true
        when(url = "http://drive-api.proton.me/") as it_is_not_secure to be_false
        when(url = "https://drive-api.proton.me:8443/") as it_uses_another_port to be_false
        when(url = "https://user@drive-api.proton.me/") as it_names_a_user to be_false
        when(url = "https://:secret@drive-api.proton.me/") as it_holds_a_password to be_false
        when(url = "https://proton.me.example.com/") as proton_is_only_a_subdomain to be_false
        when(url = "https://evilproton.me/") as the_domain_only_ends_alike to be_false
    }

    expect(reply_to::<SdkAddress>(default_address()).await) as the_default_address {
        to be_described_like_any_other { equal(reply_to::<SdkAddress>(by_id("address")).await) }

        to name_its_primary_key {
            have(primary_key_index) equal(Some(1)),
            have(keys.len()) equal(2)
        }
    }

    expect(reply_to::<Vec<u8>>(primary_private_key()).await) as the_primary_private_key {
        to equal(vec![2])
    }

    expect(reply_to::<RepeatedBytesValue>(private_keys()).await.value) as the_private_keys {
        to equal(vec![vec![1], vec![2]])
    }

    expect(public_keys_for(email).await) as the_verifying_keys {
        when(email = "me@PROTON.me") as the_address_is_the_accounts {
            to be_known_without_asking_proton { equal((vec![vec![102]], 0)) }
        }

        when(email = "someone@proton.me") as the_address_is_someone_elses {
            to be_looked_up { equal((Vec::<Vec<u8>>::new(), 1)) }
        }
    }

    expect(ask(by_id("unknown")).await) as an_unknown_address {
        to match_pattern!(Err(Error::Account(AccountError::AddressKeys)))
    }

    expect(empty_account_request().await) as an_account_request_without_a_question {
        to match_pattern!(Err(Error::UnexpectedReply))
    }

    expect(account_callback(known_host, bytes, lookup).await) as an_account_request_from_the_library {
        let known_host = true;
        let bytes = lookup_request();
        let lookup = nobody();

        to be_answered { have(public_key_count()) equal(0) }

        when(known_host = false) as the_client_is_gone {
            to be_cancelled { have(failure()) equal(Some(ErrorDomain::SuccessfulCancellation)) }
        }

        when(bytes = vec![u8::MAX]) as it_is_unreadable {
            to fail { have(failure()) equal(Some(ErrorDomain::Undefined)) }
        }

        when the_session_has_expired {
            let lookup = answered(401);

            to say_so {
                have(failure()) equal(Some(ErrorDomain::Undefined)),
                have(expired) be_true
            }
        }
    }

    expect(refused(known_host, bytes).await) as a_request_which_cannot_be_sent {
        when the_client_is_gone {
            let known_host = false;
            let bytes = incoming(DRIVE);

            to be_cancelled { equal((false, Some(ErrorDomain::SuccessfulCancellation))) }
        }

        when it_is_unreadable {
            let known_host = true;
            let bytes = vec![u8::MAX];

            to fail_without_starting { equal((false, Some(ErrorDomain::Undefined))) }
        }

        when it_leaves_proton {
            let known_host = true;
            let bytes = incoming("https://example.com/");

            to fail { equal((true, Some(ErrorDomain::Undefined))) }
        }
    }

    expect(cancelled_request().await) as a_request_the_library_gives_up_on {
        to be_reported_as_cancelled { equal(Some(ErrorDomain::SuccessfulCancellation)) }
    }

    story a_request_from_the_library_is_sent_and_its_answer_streamed {
        let api = MockServer::start().await;
        answer(&api, "access", answered(200).set_body_string("file contents")).await;
        let registration = Registration::of(host(&api)).unwrap();
        let url = format!("{}/data", api.uri());
        let (operation, response) = begin(registration.handle, &incoming(&url));
        let response = response.await.unwrap();
        let answer: HttpResponse = value(&response);
        let stream = answer.bindings_content_handle.unwrap() as isize;
        expect(operation == 0) to be_false
        expect(answer.status_code) to equal(Some(200))

        // Cancelling a finished request does nothing.
        cancel_http(operation);
        let (nothing, _) = read(stream, 0).await;
        let empty: i32 = value(&nothing);
        expect(empty) to equal(0)
        let contents = read_all(stream, 5).await;
        expect(contents) to equal("file contents".as_bytes().to_vec())

        dispose_http(stream);
        let (after_disposal, _) = read(stream, 5).await;
        expect(failure(&after_disposal)) to equal(Some(ErrorDomain::SuccessfulCancellation))
    }

    expect(body_of(pieces).await) as a_request_body {
        when it_arrives_in_pieces {
            let pieces = vec![Ok(vec![1, 2]), Ok(vec![3]), Ok(Vec::new())];

            to be_joined { be_ok_and equal(Bytes::from_static(&[1, 2, 3])) }
        }

        when it_reaches_the_size_limit {
            let pieces = vec![Ok(vec![0; MAX_REQUEST_BODY]), Ok(Vec::new())];

            to be_accepted { be_ok }
        }

        when it_is_too_large {
            let pieces = vec![Ok(vec![0; MAX_REQUEST_BODY]), Ok(vec![0])];

            to be_refused { match_pattern!(Err(Error::UnexpectedReply)) }
        }

        when a_piece_cannot_be_read {
            let pieces = vec![Ok(vec![1]), Err(Error::Cancelled)];

            to report_it { match_pattern!(Err(Error::Cancelled)) }
        }
    }
}
